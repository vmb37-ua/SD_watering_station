# Este fichero maneja el modelo de datos de las estaciones y los distintos estados en los que está
# Tiene sentido para almacenar en memoria principal las cosas que no son persistentes o no es necesario que lo sean

import sqlite3, os, json, threading
from datetime import datetime

from seguridad import clave_hash

DESCONECTADA = "DESCONECTADA"
DISPONIBLE = "DISPONIBLE"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_SERVICIO = "FUERA_SERVICIO"

# Aqui van los operarios iniciales TODO

class Estacion:
    def __init__(self, id, ubicacion, bloqueada):
        self.id = id
        self.ubicacion = ubicacion
        self.bloqueada = bloqueada     
        self.conexion = None
        self.averia = None
        # Sesión para si esta regando, etc.
        self.sesion = None

        # Clave de cifrado simetrico
        self.ip = None
        self.clave = None 
        self.clave_desde = None
         # True si se le ha revocado y hay que crear otra autenticandose
        self.revocada = False
        # True si lo ultimo que ha mandado no se ha podido descifrar (tiene otra clave)
        self.incomprensible = False
        self.registrada = None
        # Ultima actualización de WM_W
        self.clima = None
        self.ultimo_estado = DESCONECTADA

    # Va a devolver el estado actual de la estación según sus atributos
    def estado(self):
        if self.conexion is None:
            return DESCONECTADA
        if self.averia:
            return FUGA
        if self.bloqueada:
            return FUERA_SERVICIO
        if self.sesion and self.sesion["estado"] == "ACTIVO":
            return REGANDO
        # aqui manejamos el fuera de servicio cuando nos llega una alerta climática
        if self.clave is None or self.incomprensible or self.alerta_clima():
            return FUERA_SERVICIO
        return DISPONIBLE

    def alerta_clima(self):
        if self.clima and self.clima.get("alerta"):
            return self.clima.get("motivo") or "alerta climática"
        return None

    # Los motivos de inactividad para el nuevo panel del front
    def motivo(self):
        if self.conexion is None:
            return None
        if self.averia:
            return f"Avería: {self.averia}"
        if self.bloqueada:
            return "Bloqueada por CENTRAL"
        if self.clave is None:
            return "Clave revocada, pendiente de autenticarse" if self.revocada else "Sin clave de cifrado"
        if self.incomprensible:
            return "Mensajes no comprensibles"
        if self.alerta_clima():
            return f"Alerta climática: {self.alerta_clima()}"
        return None

    # Según Claude, para enviar en JSON, debemos "empaquetar" el objeto en un diccionario
    def convertir_a_diccionario(self):
        
        # Mandamos todo el estado completo como decisión de diseño, pese a que va creciendo con los cambios. Una posible mejora podría ser separar los atributos en la query de la api o en funciones
        # que lo necesiten para no sobrecargar la red. 
        dicc = {"id":self.id, "ubicacion":self.ubicacion, "estado":self.estado(), "averia":self.averia, "caudal":0, "volumen":0, "operador":None, "transcurrido":0, "duracion": 0,
                "motivo": self.motivo(), "ip": self.ip, "registrada": self.registrada, "autenticada": self.clave is not None,
                "token": clave_hash(self.clave), "token_desde": self.clave_desde, "revocada": self.revocada, "clima": self.clima}
        if self.sesion and self.sesion["estado"] == "ACTIVO":
            dicc["caudal"] = self.sesion["caudal"]
            dicc["volumen"] = self.sesion["volumen"]
            dicc["operador"] = self.sesion["operator_id"]
            dicc["transcurrido"] = self.sesion["transcurrido"]
            dicc["duracion"] = self.sesion["duracion"]
        return dicc

class Estado:
    def __init__(self, db_path):
        self.db_path = db_path
        self.estaciones = {}
        self.mensajes = []
        self.lock_mensajes = threading.Lock()

        # Codigo de Claude para acceder a la bd
        if os.path.dirname(db_path):
            os.makedirs(os.path.dirname(db_path), exist_ok=True) 

        db = sqlite3.connect(self.db_path)
        db.execute('''CREATE TABLE IF NOT EXISTS operators(id TEXT PRIMARY KEY, name NOT NULL, active INTEGER NOT NULL DEFAULT 1);''')

        db.execute('''CREATE TABLE IF NOT EXISTS stations (id TEXT PRIMARY KEY, ubicacion TEXT, status TEXT NOT NULL,
        blocked INTEGER NOT NULL DEFAULT 0, ultimo_registro TEXT);''')
        # Las BD creadas con versiones anteriores no tienen la columna ubicacion
        columnas = [fila[1] for fila in db.execute("PRAGMA table_info(stations)").fetchall()]
        if "ubicacion" not in columnas:
            db.execute("ALTER TABLE stations ADD COLUMN ubicacion TEXT")

        db.execute('''CREATE TABLE IF NOT EXISTS logs_riego (id INTEGER PRIMARY KEY AUTOINCREMENT, ws_id TEXT NOT NULL REFERENCES stations(id),
        operator_id TEXT REFERENCES operators(id), started_at TEXT, ended_at TEXT, volumen_l REAL, salida TEXT);''')

        # Decidimos crear las auditorías a parte de los logs para no romper nada, pero juegan un papel similar
        db.execute('''CREATE TABLE IF NOT EXISTS auditoria (id INTEGER PRIMARY KEY AUTOINCREMENT, fecha TEXT NOT NULL, nivel TEXT NOT NULL,
        quien TEXT, ip TEXT, accion TEXT NOT NULL, descripcion TEXT, parametros TEXT);''')

        # Operarios que se crean al arrancar
        if db.execute("SELECT COUNT(*) FROM operators").fetchone()[0] == 0:
            db.execute("INSERT INTO operators (id, name) VALUES ('OP1', 'Operario 1')")
            db.execute("INSERT INTO operators (id, name) VALUES ('OP2', 'Operario 2')")
            db.execute("INSERT INTO operators (id, name) VALUES ('OP3', 'Operario 3')")
            db.execute("INSERT INTO operators (id, name) VALUES ('OP4', 'Operario 4')")
            # Las peticiones del panel de central y de las estaciones de riego las vamos a tratar como si fuesen operarios
            db.execute("INSERT INTO operators (id, name) VALUES ('LOCAL', 'Menu de la propia estacion')")
            db.execute("INSERT INTO operators (id, name) VALUES ('CENTRAL', 'Ordenes de la central')")

        for id, ubicacion, blocked in db.execute("SELECT id, ubicacion, blocked FROM stations").fetchall():
            self.estaciones[id] = Estacion(id, ubicacion, blocked == 1)
        db.execute("UPDATE stations SET status = ?", (DESCONECTADA,))
        db.commit()
        db.close()
        self.log(f"Se han cargado {len(self.estaciones)} estaciones desde la BD")

    def log(self, texto):
        linea = datetime.now().strftime('%H:%M:%S') + " " + texto
        print("[LOG]", linea)
        with self.lock_mensajes:
            self.mensajes.append(linea)
            # Vamos a almacenar solo los ultimos 200 logs aqui
            if len(self.mensajes) > 200:
                self.mensajes.pop(0)

    def auditar(self, accion, descripcion, quien=None, ip=None, nivel="INFO", **parametros):
        # La auditoría sale a la salida de logs de railway, a l BD, y al panel de central
        evento = {"fecha": datetime.now().isoformat(timespec="seconds"), "nivel":nivel, "quien":quien, "ip": ip, "accion": accion,"descripcion": descripcion, "parametros": parametros}
        print("[AUDIT]", json.dumps(evento, ensure_ascii=False), flush=True)

        try:
            db = sqlite3.connect(self.db_path)
            db.execute("INSERT INTO auditoria (fecha, nivel, quien, ip, accion, descripcion, parametros) VALUES (?,?,?,?,?,?,?)", (evento["fecha"], nivel, quien, ip, accion, descripcion, json.dumps(parametros, ensure_ascii=False)))
            db.commit()
            db.close()
        except sqlite3.Error as e:
            print("[AUDIT] No se pudo guardar el evento:", e)

        with self.lock_mensajes:
            self.mensajes.append(datetime.now().strftime('%H:%M:%S') + f" [{nivel}] {accion}: {descripcion}")
            if len(self.mensajes) > 200:
                self.mensajes.pop(0)

    # Wrapper para las consultas de BD en la tabla de auditorias
    def auditoria(self, n=100, accion=None, quien=None):
        db = sqlite3.connect(self.db_path)
        consulta = "SELECT fecha, nivel, quien, ip, accion, descripcion, parametros FROM auditoria"
        condiciones, valores = [], []
        if accion:
            condiciones.append("accion = ?")
            valores.append(accion)
        if quien:
            condiciones.append("quien = ?")
            valores.append(quien)
        if condiciones:
            consulta += " WHERE " + " AND ".join(condiciones)
        filas = db.execute(consulta + " ORDER BY id DESC LIMIT ?", (*valores, n)).fetchall()
        db.close()
        return [{"fecha": f[0], "nivel": f[1],"quien": f[2], "ip": f[3], "accion": f[4], "descripcion":f[5], "parametros": json.loads(f[6] or "{}")} for f in filas]


    def registrar(self, id, ubicacion):
        db = sqlite3.connect(self.db_path)
        if id not in self.estaciones:
            db.execute("INSERT INTO stations (id, ubicacion, status, blocked, ultimo_registro) VALUES (?,?,?,?,?)",(id, ubicacion, DESCONECTADA, 0, datetime.now().isoformat()))
            self.estaciones[id] = Estacion(id, ubicacion, False)
            self.log(f"+ Alta de nueva estación: {id} -> [{ubicacion}]")
        else:
            # Por si se registra cun un id ya conocido
            db.execute("UPDATE stations SET ubicacion = ? WHERE id = ?", (ubicacion, id))
            self.estaciones[id].ubicacion = ubicacion
        db.commit()
        db.close()

    # Guarda en la BD el estado de la estacion id
    def persistir(self, id):
        estacion = self.estaciones[id]

        nuevo = estacion.estado()
        # Si ha cambiado de estado, vamos a registrarlo en las auditorias, por si acaso
        if nuevo != estacion.ultimo_estado:
            self.auditar("CAMBIO_ESTADO", f"{id}: {estacion.ultimo_estado or '-'} -> {nuevo}", quien=id, ip=estacion.ip,anterior=estacion.ultimo_estado, nuevo=nuevo, motivo = estacion.motivo())
            estacion.ultimo_estado = nuevo

        db = sqlite3.connect(self.db_path)
        db.execute("UPDATE stations SET status = ?, blocked = ?, ultimo_registro = ? WHERE id = ?", (estacion.estado(), int(estacion.bloqueada), datetime.now().isoformat(), id))
        db.commit()
        db.close()

    def guardar_riego(self, id, operador, inicio, fin, volumen, salida):
        db = sqlite3.connect(self.db_path)
        db.execute("INSERT INTO logs_riego (ws_id, operator_id, started_at, ended_at, volumen_l, salida) VALUES (?,?,?,?,?,?)",(id, operador, inicio, fin, volumen, salida))
        db.commit()
        db.close()

# Logica de los operarios

    def operario_valido(self, id):
        # Devuelve true si existe el id de operario y esta activo
        db = sqlite3.connect(self.db_path)
        fila = db.execute("SELECT active FROM operators WHERE id = ?", (id,)).fetchone()
        db.close()
        return fila is not None and fila[0] == 1

    def operarios(self):
        db = sqlite3.connect(self.db_path)
        filas = db.execute("SELECT id, name, active FROM operators ORDER BY id").fetchall()
        lista = []
        for id, nombre, activo in filas:
            lista.append({"id":id, "nombre":nombre, "activo": activo == 1})
        db.close()
        return lista

    def alta_operario(self, id, nombre):
        db = sqlite3.connect(self.db_path)
        db.execute("INSERT OR REPLACE INTO operators (id, name, active) VALUES (?,?,1)", (id, nombre))
        db.commit()
        db.close()
        self.log(f"+ Alta del operario {id} -> ({nombre})")

    def instantanea(self):
        # una lista de todas las estaciones como diccionarios
        lista = []
        for id in sorted(self.estaciones):
            lista.append(self.estaciones[id].convertir_a_diccionario())
        return lista

    def baja_operario(self, id):
        # no se borra para no perder el historial de riegos, solo se desactiva
        db = sqlite3.connect(self.db_path)
        cambiadas = db.execute("UPDATE operators SET active = 0 WHERE id = ?", (id,)).rowcount
        db.commit()
        db.close()
        return cambiadas>0

    def riegos(self, n=20):
        # Ultimos riegos terminados
        db = sqlite3.connect(self.db_path)
        filas = db.execute("SELECT ws_id, operator_id, started_at, ended_at, volumen_l, salida FROM logs_riego ORDER BY id DESC LIMIT ?", (n,)).fetchall()
        db.close()
        return [{"ws_id": f[0], "operador": f[1], "inicio": f[2], "fin": f[3], "volumen": f[4], "salida": f[5]} for f in filas]
