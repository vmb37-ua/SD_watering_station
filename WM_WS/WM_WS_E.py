import socket, sys, threading, time, os, json, random
from confluent_kafka import Producer, Consumer
from cryptography.fernet import Fernet, InvalidToken

STX = b'\x02'
ETX = b'\x03'
ENQ = b'\x05'
ACK = b'\x06'
NACK = b'\x15'
EOT = b'\x04'

T_REQUESTS = "watering.requests" # peticion de riego
T_COMMANDS = "watering.commands" # ordenes de central a estacion
T_EVENTS = "watering.events" # respuesta de estacion a central
T_TELEMETRY = "watering.telemetry" # caudal y volumen

ko = False # Si esta a True hay fuga y al monitor se le contesta KO
id_ws = None # El id y la ubicacion de la estacion los manda el monitor al conectarnos
ubicacion = None
hay_monitor = False # Para saber en el menu si estamos conectados al monitor
dir_kafka = None
productor = None # El productor de kafka, se crea cuando ya sabemos que estacion somos
riego = None # Los datos del riego que hay en marcha, si no se esta regando vale None
bloqueada = False # Si la central bloquea la estacion no se puede regar
clave = None # La clave de cifrado con la central, nos la pasa el monitor cuando se autentica
kafka_listo = False # Si ya estamos escuchando las ordenes de la central
no_comprensible = False # El monitor nos dice que la central no entiende nuestros mensajes (otra clave)
clima = False # Si hay alerta del tiempo (lluvia, helada...) no se empiezan riegos nuevos

def construir_trama(datos):
    lrc = 0
    for b in datos:
        lrc ^= b
    return STX + datos + ETX + bytes([lrc])

def enviar(sock, datos):
    # Igual que en el monitor, se manda la trama y se espera el ACK
    trama = construir_trama(datos.encode())
    while True:
        sock.sendall(trama)
        resp = sock.recv(1)
        if resp == ACK:
            break
        elif not resp:
            raise ConnectionError("el monitor ha cerrado")
        else:
            print("NACK, reenvio la trama")

def recibir(sock):
    buffer = b''
    while True:
        fin = buffer.find(ETX)
        if fin != -1 and len(buffer) >= fin + 2:
            datos = buffer[1:fin] # Nos saltamos el STX
            lrc = 0
            for b in datos:
                lrc ^= b
            if lrc == buffer[fin+1]:
                sock.sendall(ACK)
                return datos.decode()
            print("LRC mal, mando NACK")
            sock.sendall(NACK)
            buffer = b''
        trozo = sock.recv(1024)
        if not trozo:
            raise ConnectionError("el monitor ha cerrado")
        buffer += trozo

def enviar_kafka(topic, mensaje):
    # A todos los mensajes les ponemos el id de la estacion y van en json, como los de la central
    mensaje["ws_id"] = id_ws
    c = clave
    if c is None:
        print("No tengo clave, no le puedo mandar nada a la central")
        return
    # El json va cifrado con nuestra clave, fuera solo va el id para que la central sepa que clave usar
    datos = c.encrypt(json.dumps(mensaje).encode()).decode()
    productor.produce(topic, json.dumps({"ws_id": id_ws, "data": datos}).encode())
    productor.poll(0)

def anunciar():
    # El ONLINE solo se puede mandar si ya estamos en kafka y tenemos clave, si no la central no lo entiende
    if kafka_listo and clave is not None:
        enviar_kafka(T_EVENTS, {"type": "ONLINE"})
        print("ONLINE mandado a la central")

def al_asignar(consumer, particiones):
    global kafka_listo
    #nos colocamos al final del topic para no leer ordenes viejas
    for p in particiones:
        #pregunta a Kafka por los límites de la partición, si trada mas de 10 fuera
        p.offset = consumer.get_watermark_offsets(p, timeout=10)[1]
    consumer.assign(particiones)
    # Ahora que ya estamos escuchando avisamos a la central de que la estacion esta conectada
    kafka_listo = True
    print("Conectado a kafka")
    anunciar()

def escuchar_central():
    # Va en otro hilo, se queda leyendo las ordenes que manda la central por kafka
    global productor, bloqueada, clima
    productor = Producer({"bootstrap.servers": dir_kafka})
    # Cada engine tiene su grupo, si estuvieran en el mismo las ordenes solo le llegarian a uno
    grupo = f"engine-{id_ws}-{int(time.time())}"
    consumer = Consumer({"bootstrap.servers": dir_kafka, "group.id": grupo, "auto.offset.reset": "latest"})
    consumer.subscribe([T_COMMANDS], on_assign=al_asignar)
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error de kafka:", msg.error())
            continue
        try:
            sobre = json.loads(msg.value())
        except ValueError:
            print("Mensaje de kafka que no es json, lo ignoro")
            continue
        # Las ordenes de todas las estaciones van por el mismo topic, solo nos interesan las nuestras
        if sobre.get("ws_id") != id_ws:
            continue
        # Solo hacemos caso a lo que venga cifrado con nuestra clave, si alguien lo cambia por el camino no se descifra
        c = clave
        if c is None:
            print("Orden ignorada, no tengo clave para leerla")
            continue
        try:
            orden = json.loads(c.decrypt(sobre["data"].encode()))
        except (InvalidToken, KeyError, ValueError):
            print("Mensajes de WM_Central no comprensibles, orden ignorada")
            continue
        print("Orden de la central:", orden["type"])
        if orden["type"] == "START":
            empezar_riego(orden)
        elif orden["type"] == "STOP":
            if riego is not None:
                parar_riego("STOP")
                # Volvemos a sacar el menu porque con las lineas del riego se habia quedado arriba
                pintar_menu()
        elif orden["type"] == "BLOCK":
            bloqueada = True
            parar_riego("BLOCKED")
            pintar_menu()
        elif orden["type"] == "UNBLOCK":
            bloqueada = False
            pintar_menu()
        elif orden["type"] == "STATE":
            # La central nos dice si estabamos bloqueados y si hay alerta del tiempo
            antes = (bloqueada, clima)
            bloqueada = bool(orden.get("blocked"))
            clima = bool(orden.get("weather"))
            # El riego que ya va sigue hasta el final, solo no se empiezan otros
            if antes != (bloqueada, clima):
                pintar_menu()

def empezar_riego(orden):
    global riego
    peticion = orden["request_id"]
    # Si hay fuga, esta bloqueada o ya estamos regando no se puede empezar otro riego y se lo decimos a la central
    if bloqueada:
        print("Riego rechazado, la estacion esta bloqueada")
        enviar_kafka(T_EVENTS, {"type": "REJECTED", "request_id": peticion, "reason": "Estacion bloqueada por la central"})
        return
    if ko:
        print("Riego rechazado, hay una fuga")
        enviar_kafka(T_EVENTS, {"type": "REJECTED", "request_id": peticion, "reason": "Fuga detectada en la estacion"})
        return
    if clima:
        print("Riego rechazado, hay alerta del tiempo")
        enviar_kafka(T_EVENTS, {"type": "REJECTED", "request_id": peticion, "reason": "Alerta climatica"})
        return
    if riego is not None:
        print("Riego rechazado, ya estamos regando")
        enviar_kafka(T_EVENTS, {"type": "REJECTED", "request_id": peticion, "reason": "Ya hay un riego en curso"})
        return
    riego = {"request_id": peticion, "duracion": int(orden["duration_s"]), "segundos": 0, "volumen": 0.0}
    print(f">>> VALVULA ABIERTA, regando {riego['duracion']} s")
    enviar_kafka(T_EVENTS, {"type": "STARTED", "request_id": peticion})

def parar_riego(motivo):
    # Cierra la valvula y le manda a la central el resumen del riego
    global riego
    if riego is None:
        return
    segundos = riego["segundos"]
    print(f"<<< VALVULA CERRADA ({motivo}), {riego['volumen']:.1f} L en {segundos} s")
    enviar_kafka(T_EVENTS, {"type": "FINISHED", "request_id": riego["request_id"], "reason": motivo, "volume_l": round(riego["volumen"], 2), "elapsed_s": segundos})
    riego = None

def regar():
    # Va en otro hilo, cada segundo mira si hay un riego en marcha y manda el caudal y el volumen
    while True:
        time.sleep(1)
        r = riego
        if r is None:
            continue
        # No tenemos caudalimetro de verdad, nos inventamos un caudal cerca de 20 litros por minuto
        caudal = round(random.uniform(18, 22), 2)
        r["volumen"] += caudal / 60
        r["segundos"] += 1
        segundos = r["segundos"]
        enviar_kafka(T_TELEMETRY, {"request_id": r["request_id"], "flow_lpm": caudal, "volume_l": round(r["volumen"], 2), "elapsed_s": segundos})
        print(f"regando... {caudal} L/min, {r['volumen']:.1f} L, {segundos}/{r['duracion']} s")
        if segundos >= r["duracion"]:
            parar_riego("TIMEOUT")
            pintar_menu()

def pedir_riego():
    # El riego desde la estacion se pide a la central igual que lo haria un operario, y ella nos manda el START
    if productor is None:
        print("Todavia no estamos conectados a kafka")
        return
    # Si la estacion no esta libre la central lo iba a denegar, asi que ni lo mandamos
    if estado() != "DISPONIBLE":
        print("No se puede pedir riego, la estacion esta", estado())
        return
    try:
        duracion = int(input("Segundos de riego: "))
    except ValueError:
        print("Eso no es un numero")
        return
    # La central solo deja regar entre 1 segundo y 1 hora, si no lo deniega y aqui no nos enterariamos
    if duracion < 1 or duracion > 3600:
        print("Duracion no valida, tiene que ser entre 1 y 3600 segundos")
        return
    # LOCAL es el operario que tiene la central para los riegos que se piden desde la propia estacion
    enviar_kafka(T_REQUESTS, {"operator_id": "LOCAL", "duration_s": duracion})
    print("Riego pedido a la central")

def estado():
    # Devuelve en que estado esta la estacion para sacarlo en el menu
    if not hay_monitor:
        return "SIN MONITOR"
    if clave is None:
        return "SIN CLAVE"
    if no_comprensible:
        return "MENSAJES NO COMPRENSIBLES"
    if bloqueada:
        return "BLOQUEADA"
    if ko:
        return "FUGA"
    if riego is not None:
        return "REGANDO"
    if clima:
        return "ALERTA CLIMA"
    return "DISPONIBLE"

def pintar_menu():
    print(f"--- {id_ws} ({ubicacion}) estado: {estado()} ---")
    print("1. Pedir riego")
    print("2. Parar riego")
    if ko:
        print("k. Arreglar fuga")
    else:
        print("k. Simular fuga")
    print("3. Ver estado")
    print("0. Salir")

def menu():
    # Va en un hilo aparte porque el input se queda parado esperando y no dejaria contestar al monitor
    global ko
    # Hasta que el monitor no nos dice que estacion somos no sacamos el menu
    while id_ws is None:
        time.sleep(1)
    while True:
        pintar_menu()
        try:
            opcion = input()
        except EOFError:
            # Sin teclado (docker sin -it) el engine sigue pero sin menu, igual que el monitor
            print("Sin teclado, el menu no funciona")
            return
        if opcion == "k":
            ko = not ko
            if ko:
                print("FUGA simulada, ahora contesto KO al monitor")
                # Con fuga no se puede seguir regando
                parar_riego("LEAK")
            else:
                print("Fuga arreglada, vuelvo a contestar OK")
        elif opcion == "1":
            pedir_riego()
        elif opcion == "2":
            if riego is None:
                print("No hay ningun riego en marcha")
            else:
                parar_riego("MANUAL")
        elif opcion == "3":
            print("Estado:", estado())
        elif opcion == "0":
            print("Engine apagado")
            os._exit(0)
        else:
            print("Opcion no valida")

def main():
    global id_ws, ubicacion, hay_monitor, dir_kafka, clave, no_comprensible
    # WM_WS_E.py <ip_kafka:puerto> <ip_monitor:puerto>
    if len(sys.argv) != 3:
        print("Uso: python WM_WS_E.py <ip_kafka:puerto> <ip_monitor:puerto>")
        sys.exit(1)

    dir_kafka = sys.argv[1]
    dir_monitor = (sys.argv[2]).split(":")
    ip_monitor = dir_monitor[0]
    puerto_monitor = int(dir_monitor[1])

    print(f"Engine --> monitor {ip_monitor}:{puerto_monitor}, kafka en {dir_kafka}")

    threading.Thread(target=menu, daemon=True).start()

    while True:
        # Si el monitor no esta arrancado o se cae, lo volvemos a intentar cada 2 segundos
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as monitor:
                monitor.connect((ip_monitor,puerto_monitor))
                # El monitor pregunta cada segundo, si en 5 no dice nada es que se ha caido
                monitor.settimeout(5)
                print("Conectado al monitor")
                hay_monitor = True

                # El monitor pregunta cada segundo y le contestamos como estamos
                while True:
                    mensaje = recibir(monitor)
                    if mensaje.startswith("SALUD"):
                        # El numero de latido lo manda el monitor, SALUD#<numero>
                        if ko:
                            enviar(monitor, "KO")
                            #print(latidos, "latidos KO")
                        else:
                            enviar(monitor, "OK")
                            #print(latidos, "latidos")
                    elif mensaje.startswith("ID"):
                        # ID#<id>#<ubicacion>
                        partes = mensaje.split("#")
                        primera_vez = id_ws is None
                        id_ws = partes[1]
                        ubicacion = partes[2]
                        print(f"Soy la estacion {id_ws} ({ubicacion})")
                        # Kafka se arranca solo la primera vez, si el monitor se cae y vuelve ya esta arrancado
                        if primera_vez:
                            threading.Thread(target=escuchar_central, daemon=True).start()
                            threading.Thread(target=regar, daemon=True).start()
                    elif mensaje.startswith("CLAVE"):
                        # CLAVE#<clave>, viene vacia si la central nos la ha revocado
                        valor = mensaje.split("#", 1)[1]
                        if valor:
                            clave = Fernet(valor.encode())
                            print("Clave nueva del monitor")
                            anunciar()
                        else:
                            # Sin clave no podemos hablar con la central, asi que cerramos la valvula
                            parar_riego("SIN_CLAVE")
                            clave = None
                            print("Sin clave, esperando a que el monitor se autentique")
                        pintar_menu()
                    elif mensaje.startswith("AVISO"):
                        # AVISO#NO_COMPRENSIBLE o AVISO#OK, segun si la central entiende lo que manda la estacion
                        no_comprensible = mensaje.split("#")[1] == "NO_COMPRENSIBLE"
                        if no_comprensible:
                            print("Mensajes con WM_Central no comprensibles")
                        else:
                            print("La central vuelve a entender los mensajes")
                        pintar_menu()
        except OSError:
            hay_monitor = False
            print("No hay monitor, lo intento otra vez")
            time.sleep(2)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Engine apagado")
        # Se cierra con os._exit en vez de un exit normal porque con el normal se quedaba colgado,
        # el hilo del teclado sigue esperando una tecla
        os._exit(0)
