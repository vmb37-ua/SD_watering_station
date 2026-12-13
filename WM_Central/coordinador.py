import json, threading, time, uuid
from datetime import datetime
# Librerias para manejar kafka desde python
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from estado import DISPONIBLE
from seguridad import generar_clave, sobre, abrir_sobre

# Lista de topics de kafka
T_REQUESTS = "watering.requests" # peticion de riego
T_COMMANDS = "watering.commands" # ordenes de central a estacion
T_TELEMETRY = "watering.telemetry" # caudal y vloumen
T_EVENTS = "watering.events" # respuesta de estacion a central
T_NOTIFICATIONS = "watering.notifications" # comunicacion de los pasos al operario, resumen
TOPICS = [T_REQUESTS, T_COMMANDS, T_TELEMETRY, T_EVENTS, T_NOTIFICATIONS]

TIMEOUT_AUTORIZACION = 5 # segundos que se esperan a que la estacion acepte inicio
PERIODO_LISTA = 2 # cada cuanto se envia la lista de estaciones a los operarios
PERIODO_REGISTRY = 5

MOTIVOS = {
    "TIMEOUT": "tiempo límite alcanzado",
    "MANUAL": "finalizado desde el menú de la estación",
    "LEAK": "fuga o avería detectada",
    "BLOCKED": "estación bloqueada por CENTRAL",
    "CENTRAL": "parado por CENTRAL",
    "DESCONEXION": "estación desconectada de CENTRAL",
    "REINICIO": "el engine de la estación se ha reiniciado",
    "REVOCADA": "clave de cifrado revocada por CENTRAL",
    "BAJA": "estación dada de baja en WM_Registry",
}

def alFinal(consumer, particiones):
    # Las particiones de kafka solo las puede leer uno del mismo grupo, y nos interesa que sea en el ultimo offset
    # Esta funcion coloca al consumidor en el ultimo offset de las particiones para que lea inmediatamente los mensajes mas recientes
    for p in particiones:
        p.offset = consumer.get_watermark_offsets(p, timeout=10)[1]
    consumer.assign(particiones)

class Coordinador:
    def __init__(self, estado, broker, registry):
        self.estado = estado
        self.broker = broker
        self.registry = registry
        self.producer = Producer({"bootstrap.servers": broker})
        self.ultimo_rechazo = {}

    def arrancar(self):
        threading.Thread(target=self._bucle_consumo, daemon=True).start()
        threading.Thread(target=self._bucle_periodico, daemon=True).start()
        threading.Thread(target=self._bucle_registry, daemon=True).start()

    # Esta funcion crea los topics si no existen, solo con 1 particion
    def _crear_topics(self):
        admin = AdminClient({"bootstrap.servers": self.broker})
        while True:
            try:
                existentes = admin.list_topics(timeout=5).topics
                nuevos = [NewTopic(t, num_partitions=1, replication_factor=1) for t in TOPICS if t not in existentes]
                for t, futuro in admin.create_topics(nuevos).items() if nuevos else []:
                    try:
                        futuro.result()
                        self.estado.log(f"Topic {t} creado")
                    except Exception as e:
                        self.estado.log(f"No se pudo crear el topic {t}: {e}")
                return
            except KafkaException as e:
                self.estado.log(f"Kafka ({self.broker}) no disponible, reintentando... ({e})")
                time.sleep(3)

    def enviar(self, topic, mensaje):
        # Publicamos al topic en formato json. El encode es para que cuadre la codificación de texto utf8
        self.producer.produce(topic, json.dumps(mensaje).encode())
        # poll quita tras x segundos el reporte del envío de la cola de la libreria. Si se acumularan se llenaria ese buffer
        self.producer.poll(0)

    # El operador ** es para hacer funciones poliadicas, recibo cualquier numero de argumentos nombrados.
    def comando(self, id, tipo, **cosas):
        est = self.estado.estaciones.get(id)
        if est is None or est.clave is None:
            self.estado.log(f"No se envía {tipo} a {id}: la estación no tiene clave de cifrado")
            return
        self.enviar(T_COMMANDS, sobre(id, est.clave, {"type": tipo, "ws_id": id, **cosas}))

    def notificar(self, operador, peticion, estacion, tipo, texto, **cosas):
        self.estado.log(f"[OP {operador} -> EST {estacion}] {texto}")
        self.enviar(T_NOTIFICATIONS, {"type": tipo, "operator_id":operador, "request_id":peticion, "ws_id":estacion, "msg":texto, "ts": time.time(), **cosas})

    def _bucle_consumo(self):
        self._crear_topics()
        # Creamos el consumidor con un grupo único cada vez (en el mismo grupo dos instancias no podrian leer la misma partición) y suscribimos a los topics que vamos a leer
        consumer = Consumer({"bootstrap.servers": self.broker, "group.id": f"wm-central-{uuid.uuid4().hex[:8]}","auto.offset.reset": "latest"})
        consumer.subscribe([T_REQUESTS, T_EVENTS, T_TELEMETRY], on_assign=alFinal)
        self.estado.log(f"Conectado a Kafka en {self.broker}")
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                self.estado.log(f"Error de Kafka: {msg.error()}")
                continue
            try:
                datos = json.loads(msg.value())
                if msg.topic() == T_REQUESTS:
                    if "data" in datos:
                        datos = self.descifrar(datos)
                        if datos is None:
                            continue
                        datos["operator_id"] = "LOCAL"
                    elif datos.get("operator_id") == "LOCAL":
                        self.estado.auditar("MENSAJE_RECHAZADO", f"Petición LOCAL sin cifrar para {datos.get('ws_id')}", quien="LOCAL", ip=datos.get("ip"), nivel="WARN")
                        continue
                    self.peticion(datos)
                    continue
                datos = self.descifrar(datos)
                if datos is None:
                    continue
                if msg.topic() == T_EVENTS:
                    self.evento(datos)
                elif msg.topic() == T_TELEMETRY:
                    self.telemetria(datos)
            except Exception as e:
                self.estado.log(f"Mensaje inválido en {msg.topic()}: {e}")

    def _bucle_periodico(self):
        ultimo_snapshot = 0
        while True:
            time.sleep(1)
            ahora = time.time()
            # Recogemos las peticiones caducadas si existe una sesion (pendiente o activa) y ademas está pendiente y ya le tocaba regar
            caducadas = [e.id for e in self.estado.estaciones.values() if e.sesion and e.sesion["estado"] == "PENDIENTE" and e.sesion["limite"] < ahora]
            # Cerramos la sesión de las que no han contestado (aparentemente rotas)
            for ws in caducadas:
                self.cerrar_sesion(ws, "La estación no ha respondido a la solicitud de autorización")
            # Cada PERIODO_SANPSHOT segundos enviamos la lista de las estaciones a los operarios
            if ahora - ultimo_snapshot >= PERIODO_LISTA:
                ultimo_snapshot = ahora
                self.enviar(T_NOTIFICATIONS, {"type": "SNAPSHOT", "operator_id": "*", "stations": self.estado.instantanea()})

    def peticion(self, mensaje):
        # Nos aseguramos de que se pasen los parametros aunque alguno no exista. Si no hay id se genera un hexadecimal del UUID para esta instancia
        operario, estacion = mensaje.get("operator_id", "?"), mensaje.get("ws_id", "?")
        ip = mensaje.get("ip")
        if operario == "LOCAL" and estacion in self.estado.estaciones:
            ip = self.estado.estaciones[estacion].ip
        self.solicitar_riego(operario, estacion, mensaje.get("duration_s", 30), mensaje.get("request_id") or uuid.uuid4().hex[:8], ip)

    def validar(self, operario, estacion, duracion):
        # Devolvemos el motivo por el que no se permite el uso del operario sobre la estacion
        if not self.estado.operario_valido(operario):
            return f"El operario {operario} no está dado de alta en CENTRAL"
        if duracion <= 0 or duracion > 3600:
            return "Duración no válida (1-3600 s)"
        est = self.estado.estaciones.get(estacion)
        if est is None:
            return f"La estación {estacion} no existe"
        if est.estado() != DISPONIBLE:
            return f"La estacion {estacion} no está disponible (estado {est.estado()})"
        if est.sesion:
            return f"La estación {estacion} ya tiene un riego en curso o pendiente"
        return None

    def solicitar_riego(self, operario, estacion, tiempo, peticion, ip=None):
        try:
            duracion = int(tiempo)
        except (TypeError, ValueError):
            duracion = -1
            
        self.notificar(operario, peticion, estacion, "INFO", f"Petición {peticion} recibida: regar {estacion} durante {duracion}s")  
        self.estado.auditar("RIEGO_SOLICITADO", f"{operario} pide regar {estacion} durante {duracion}s", quien=operario, ip=ip, ws_id=estacion, request_id=peticion, duracion=duracion)
        motivo = self.validar(operario, estacion, duracion)
        if motivo:
            self.estado.auditar("RIEGO_DENEGADO", motivo, quien=operario, ip=ip, nivel="WARN", ws_id=estacion, request_id=peticion)
            self.notificar(operario, peticion, estacion, "DENIED", f"Riego denegado: {motivo}", reason=motivo)
            return

        # Creamos la sesion pendiente de la estacion en el modelo y enviamos el comando a la estacion
        self.estado.estaciones[estacion].sesion = {
            "request_id": peticion, "operator_id": operario, "estado": "PENDIENTE", "duracion": duracion,
            "limite": time.time() + TIMEOUT_AUTORIZACION, "inicio": None, "caudal": 0, "volumen": 0, "transcurrido": 0}
        self.notificar(operario, peticion, estacion, "INFO", f"Comprobaciones OK. Solicitando autorización a la estación {estacion}...")
        self.comando(estacion, "START", request_id=peticion, operator_id=operario, duration_s=duracion)

    # Devuelve la sesion de una estacion si esta corresponde a la que se pasa como argumento
    def sesion(self, estacion, peticion):
        est = self.estado.estaciones.get(estacion)
        if est and est.sesion and est.sesion["request_id"] == peticion:
            return est.sesion
        return None

    # Cierra y elimina la sesion de una estacion
    def cerrar_sesion(self, estacion, motivo, volumen=None, duracion=None):
        est = self.estado.estaciones.get(estacion)
        if est is None or est.sesion is None:
            return
        ses = est.sesion
        est.sesion = None
        # Si no devuelve nada enviamos el mismo motivo
        texto_motivo = MOTIVOS.get(motivo, motivo)
        self.estado.auditar("RIEGO_FINALIZADO" if ses["estado"] != "PENDIENTE" else "RIEGO_DENEGADO", f"{estacion}: {texto_motivo}", quien=ses["operator_id"],
                            ip=est.ip, ws_id=estacion, request_id=ses["request_id"], volumen=volumen, motivo=motivo)
        if ses["estado"] == "PENDIENTE":
            self.notificar(ses["operator_id"], ses["request_id"], estacion, "DENIED", f"Riego DENEGADO: {texto_motivo}", reason=texto_motivo)
        else:
            # Si no conocemos volumen y duracion por interrupcion abrupta podemos usar los que se pasen por parametro
            volumen = ses["volumen"] if volumen is None else float(volumen)
            duracion = time.time() - ses["inicio"] if duracion is None else float(duracion)

            # Después guardamos en la base de datos como riego finalizado y notificamos al operario 
            self.estado.guardar_riego(estacion, ses["operator_id"], datetime.fromtimestamp(ses["inicio"]).isoformat(),datetime.now().isoformat(), volumen, motivo)
            self.notificar(ses["operator_id"], ses["request_id"], estacion, "SUMMARY", f"Riego FINALIZADO en {estacion} ({texto_motivo}). Volumen total: {volumen:.1f} L. Duración: {duracion:.0f} s",volume_l=round(volumen, 2), duration_s=round(duracion), reason=texto_motivo)
        self.estado.persistir(estacion)

    def evento(self, m):
        estacion, tipo, peticion = m.get("ws_id"), m.get("type"), m.get("request_id")
        est = self.estado.estaciones.get(estacion)
        if est is None:
            self.estado.log(f"Evento {tipo} sobre una estacion que no esxiste: {estacion}")
            return
        
        s = self.sesion(estacion, peticion)
        # Aqui manejamos los diferentes evntos que pueden llegar de la estacion y mantenemos la consistencia con el modelo y BD
        if tipo == "ONLINE":
            self.estado.log(f"Motor de {estacion} conectado a Kafka")
            # Si ya existia una sesion la reiniciamos y mantenemos su estado de bloqueo
            if est.sesion:
                self.cerrar_sesion(estacion, "REINICIO")
            self.enviar_estado(estacion)
        elif tipo == "STARTED" and s:
            s["estado"] = "ACTIVO"
            s["inicio"] = time.time()
            self.estado.persistir(estacion)
            self.estado.auditar("RIEGO_INICIADO", f"Electroválvula de {estacion} abierta ({s['duracion']} s)", quien=s["operator_id"], ip=est.ip, ws_id=estacion, request_id=peticion)
            self.notificar(s["operator_id"], peticion, estacion, "AUTHORIZED", f"Riego AUTORIZADO. Electroválvula de {estacion} abierta ({s['duracion']} s)", duration_s=s["duracion"])
        elif tipo == "REJECTED" and s:
            self.cerrar_sesion(estacion, f"La estación ha rechazado el riego ({m.get('reason')})")
        elif tipo == "FINISHED" and s:
            self.cerrar_sesion(estacion, m.get("reason", "?"), m.get("volume_l"), m.get("elapsed_s"))
        else:
            self.estado.log(f"Evento {tipo} de {estacion} ignorado (petición {peticion} no activa)")

    # Actualizamos la telemetria del riego y la notificacion al operario
    def telemetria(self, m):
        estacion = m.get("ws_id")
        s = self.sesion(estacion, m.get("request_id"))
        if not s or s["estado"] != "ACTIVO":
            return
        s["caudal"] = m["flow_lpm"]
        s["volumen"] = m["volume_l"]
        s["transcurrido"] = m["elapsed_s"]
        operador = s["operator_id"]
        peticion = s["request_id"]
        self.enviar(T_NOTIFICATIONS, {"type":"TELEMETRY", "operator_id":operador, "request_id":peticion, "ws_id":estacion,"flow_lpm": m["flow_lpm"], "volume_l": m["volume_l"], "elapsed_s": m["elapsed_s"]})

    def conectar(self, estacion, token):
        est = self.estado.estaciones[estacion]
        # El token es el numero de conexion que genera el iterador en central
        est.conexion = token 
        est.averia = None
        self.estado.persistir(estacion)
        self.estado.log(f"Estación {estacion} autenticada y conectada -> {est.estado()}")
        # Si la central la bloquea mientras esta apagada se acutaliza
        self.enviar_estado(estacion)

    def desconectar(self, estacion, token):
        est = self.estado.estaciones.get(estacion)
        # Si el token no coincide es que se ha reconectado por otra conexion de socket
        if est is None or est.conexion != token:
            return
        est.conexion = None
        if est.sesion:
            self.comando(estacion, "STOP")
            self.cerrar_sesion(estacion, "DESCONEXION")
        est.clave = None
        self.estado.persistir(estacion)
        self.estado.auditar("DESCONEXION", f"Estación {estacion} DESCONECTADA", quien=estacion, ip=est.ip, nivel="WARN")

    def alerta(self, estacion, motivo):
        est = self.estado.estaciones[estacion]
        est.averia = motivo
        if est.sesion:
            self.comando(estacion, "STOP")
            self.cerrar_sesion(estacion, "LEAK")
        self.estado.persistir(estacion)
        self.estado.auditar("FUGA", f"[!] ALERTA en {estacion}: {motivo} -> FUGA", quien=estacion, ip=est.ip, nivel="WARN")

    def limpiar(self, estacion):
        est = self.estado.estaciones[estacion]
        est.averia = None
        self.estado.persistir(estacion)
        self.estado.auditar("FUGA_RESUELTA", f"Avería de {estacion} resuelta -> {est.estado()}", quien=estacion, ip=est.ip)

    # Alta del operario para la api
    def alta_operario(self, id, nombre, ip):
            id = str(id or "").strip()
            if not id:
                return "Falta el id del operario"
            
            nombre = str(nombre or "").strip() or id
            self.estado.alta_operario(id, nombre)
            self.estado.auditar("OPERARIO_ALTA", f"Alta del operario {id} ({nombre})", quien="PANEL", ip=ip)
            return None

    # Lista de info de los riegos en curso
    def riegos_en_curso(self):
            lista = []
            for e in list(self.estado.estaciones.values()):
                sesion = e.sesion
                if sesion:
                    lista.append({"ws_id": e.id, "request_id": sesion["request_id"], "operador": sesion["operator_id"], "estado": sesion["estado"], "duracion": sesion["duracion"], "transcurrido": sesion["transcurrido"], "caudal": sesion["caudal"], "volumen": sesion["volumen"]})
            return lista

    def orden(self, accion, destino, duracion=30, ip=None):
        if destino == "*":
            destinos = list(self.estado.estaciones)  
        else:
            destinos = [destino]

        for id in destinos:
            est = self.estado.estaciones.get(id)
            if est is None:
                return f"La estación {id} no existe"
            if accion == "START":
                self.solicitar_riego("CENTRAL", id, duracion, uuid.uuid4().hex[:8], ip)
            elif accion == "BLOCK":
                est.bloqueada = True
                self.comando(id, "BLOCK")
                if est.sesion:
                    self.cerrar_sesion(id, "BLOCKED")
                self.estado.persistir(id)
                self.estado.auditar("BLOQUEO", f"CENTRAL bloquea {id} -> FUERA DE SERVICIO", quien="CENTRAL", ip=ip, ws_id=id)
            elif accion == "UNBLOCK":
                est.bloqueada = False
                self.comando(id, "UNBLOCK")
                self.estado.persistir(id)
                self.estado.auditar("DESBLOQUEO", f"CENTRAL desbloquea {id} -> {est.estado()}", quien="CENTRAL", ip=ip, ws_id=id)
            else:
                return f"Acción {accion} desconocida"
        return None

    def revocar(self, estacion, quien="CENTRAL", ip=None):
        # Borra la clave de una WS y se queda fuera de servicio
        est = self.estado.estaciones.get(estacion)
        if est is None:
            return f"La estación {estacion} no existe"
        if est.clave is None:
            return f"La estación {estacion} no tiene ninguna clave activa"
        
        if est.sesion:
            self.comando(estacion, "STOP")
        est.clave = None
        est.revocada = True
        self.cerrar_sesion(estacion, "REVOCADA")
        self.estado.persistir(estacion)
        self.estado.auditar("CLAVE_REVOCADA", f"Clave de {estacion} revocada, queda FUERA DE SERVICIO hasta que se autentique",quien=quien, ip=ip, nivel="WARN", ws_id=estacion)
        return None

    def clima(self, estacion, parte, ip=None):
        # Parte del tiempo para central. Se ejecuta al cambiar la alerta
        est = self.estado.estaciones.get(estacion)
        if est is None:
            return f"La estación {estacion} no existe"
        
        if parte is not None and parte.get("error"):
            # WM_W no llega a OpenWeather: nos quedamos con el ultimo parte que habia y lo marcamos
            if est.clima is None:
                est.clima = {"ciudad": parte.get("ciudad"), "temperatura": None, "descripcion": None, "alerta": False, "motivo": None}
            if not est.clima.get("error"):
                est.clima["error"] = parte["error"]
                self.estado.auditar("CLIMA_NO_DISPONIBLE", f"{estacion}: {parte['error']}", quien="WM_W", ip=ip, nivel="WARN", ws_id=estacion)
            return None

        sin_datos = est.clima is not None and est.clima.get("error")
        antes = est.alerta_clima()
        if parte is None:
            est.clima = None
        else:
            est.clima = {"ciudad": parte.get("ciudad"), "temperatura": parte.get("temperatura"), "descripcion": parte.get("descripcion"),"alerta": bool(parte.get("alerta")), "motivo": parte.get("motivo"), "fecha": datetime.now().isoformat(timespec="seconds")}
        
        ahora = est.alerta_clima()
        if sin_datos and parte is not None:
            self.estado.auditar("CLIMA_RESTAURADO", f"{estacion}: vuelve a haber datos de OpenWeather", quien="WM_W", ip=ip, ws_id=estacion)
        if bool(antes) == bool(ahora):
            return None
        if ahora:
            regando = est.sesion is not None and est.sesion["estado"] == "ACTIVO"
            # Avisamos de que detendremos el riego en su caso de alerta
            extra = ". El riego en curso terminará con normalidad" if regando else ""
            self.estado.auditar("CLIMA_ALERTA", f"Alerta climática en {estacion} ({est.clima.get('ciudad')}): {ahora}{extra}", quien="WM_W", ip=ip, nivel="WARN", ws_id=estacion, ciudad=est.clima.get("ciudad"), temperatura=est.clima.get("temperatura"), tiempo=est.clima.get("descripcion"))
        else:
            self.estado.auditar("CLIMA_OK", f"Alerta climática cancelada en {estacion}, se restaura", quien="WM_W", ip=ip, ws_id=estacion)
        
        self.enviar_estado(estacion)
        self.estado.persistir(estacion)
        return None

    def _bucle_registry(self):
        # En bucle miramos que estaciones están dadas de alta en registry para ensenarlo en el panel y para poner fuera de servicio a las que se han dado de baja
        
        sin_registry = False
        while True:
            time.sleep(PERIODO_REGISTRY)
            lista = self.registry.listar()
            if lista is None:
                if not sin_registry:
                    self.estado.log("No se puede consultar la lista de WM_Registry")
                    sin_registry = True
                continue
            sin_registry = False
            registradas = {e["id"]: e for e in lista}
            for id, e in registradas.items():
                est = self.estado.estaciones.get(id)
                if est is None or est.ubicacion != e["ubicacion"]:
                    self.estado.registrar(id, e["ubicacion"])
                self.estado.estaciones[id].registrada = True
            for id, est in list(self.estado.estaciones.items()):
                if id in registradas or est.registrada is False:
                    continue
                est.registrada = False
                if est.sesion:
                    self.comando(id, "STOP")
                est.clave = None
                self.cerrar_sesion(id, "BAJA")
                self.estado.persistir(id)
                self.estado.auditar("WS_BAJA", f"{id} ya no está en WM_Registry, se retira su clave", quien=id, ip=est.ip, nivel="WARN")

    def autenticar(self, estacion, token_auth, conexion, ip):
        # Intermedia entre la estación y el registry para generar una clave nueva de forma segura para la WS (un dolor de cabeza)
        clave = generar_clave()

        datos, motivo = self.registry.autenticar(estacion, token_auth, clave)
        if datos is None:
            self.estado.auditar("AUTH_KO", f"Autenticación fallida de {estacion}: {motivo}", quien=estacion, ip=ip, nivel="WARN")
            return None, motivo
        
        est = self.estado.estaciones.get(estacion)
        if est is None or est.ubicacion != datos["ubicacion"]:
            self.estado.registrar(estacion, datos["ubicacion"])
            est = self.estado.estaciones[estacion]

        est.registrada = True
        est.clave = clave
        est.clave_desde = datetime.now().isoformat(timespec="seconds")
        est.revocada = False
        est.incomprensible = False
        est.ip = ip
        self.estado.auditar("AUTH_OK", f"{estacion} autenticada, nueva clave de cifrado entregada", quien=estacion, ip=ip)
        self.conectar(estacion, conexion)
        return datos, None

    # Le manda al engine si esta bloquedo o si hay alerta
    def enviar_estado(self, id):
        est = self.estado.estaciones[id]
        self.comando(id, "STATE", blocked=est.bloqueada, weather=bool(est.alerta_clima()))

    def rechazar(self, ws_id, motivo):
        # Rechaza un mensaje que no se puede descifrar
        ahora = time.time()
        if ahora - self.ultimo_rechazo.get(ws_id, 0) > 10:
            self.ultimo_rechazo[ws_id] = ahora
            est = self.estado.estaciones.get(ws_id)
            self.estado.auditar("MENSAJE_RECHAZADO", f"Mensaje de {ws_id} descartado: {motivo}", quien=ws_id, ip=est.ip if est else None, nivel="WARN")

    def descifrar(self, s):
        # Abre el sobre de cifrado de kafka y comprueba el id de ws
        ws_id = s.get("ws_id")
        est = self.estado.estaciones.get(ws_id)

        if est is None:
            self.rechazar(ws_id, "estación desconocida")
            return None
        
        if "data" not in s:
            self.rechazar(ws_id, "mensaje sin cifrar")
            return None
        
        if est.clave is None:
            self.rechazar(ws_id, "la estación no tiene clave activa")
            return None
        
        m = abrir_sobre(est.clave, s)
        if m is None:
            # Rechazamos si no podemos descifrar
            self.rechazar(ws_id, "no se puede descifrar con su clave")
            self.no_comprensible(ws_id, True)
            return None
        
        # El id de dentro (cifrado) tiene que coincidir con el de fuera o si no la rechazamos
        if m.get("ws_id") != ws_id:
            self.rechazar(ws_id, "el id cifrado no coincide")
            return None
        self.no_comprensible(ws_id, False)
        return m

    def no_comprensible(self, ws_id, si):
        # Si la WS tiene otra clave no entendemos nada de lo que manda: fuera de servicio hasta que vuelva a cuadrar
        est = self.estado.estaciones.get(ws_id)
        if est is None or est.incomprensible == si:
            return
        est.incomprensible = si
        if si:
            self.estado.auditar("MENSAJES_NO_COMPRENSIBLES", f"{ws_id} manda mensajes no comprensibles (otra clave), FUERA DE SERVICIO", quien=ws_id, ip=est.ip, nivel="WARN")
        else:
            self.estado.auditar("CLAVE_OK", f"{ws_id} vuelve a usar la clave buena, se restaura", quien=ws_id, ip=est.ip)
        self.estado.persistir(ws_id)
