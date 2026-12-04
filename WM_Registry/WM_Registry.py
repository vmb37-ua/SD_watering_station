# WM_Registry - Release 2
# API REST para dar de alta / baja las WS. Va por HTTPS.
# Uso: python WM_Registry.py <puerto> [--db registry.db]
#
# Uso: python WM_Registry.py <puerto> [--db registry.db] [--cert registry.crt --key registry.key]
#
# Rutas:
#   PUT    /api/ws/<id>   -> alta de la WS (id + ubicacion), devuelve la credencial
#   GET    /api/ws/<id>   -> consultar si la WS esta registrada
#   GET    /api/ws        -> lista de todas las WS registradas (solo la central)
#   DELETE /api/ws/<id>   -> baja de la WS (la propia WS con su token, o la central)
#   POST   /api/auth      -> la central comprueba el token de una WS
#
# La WS nunca manda su credencial. Manda un token, que es su id cifrado con la credencial.
# Solo lo puede fabricar quien tiene la credencial, y como Fernet mete la hora dentro
# aqui miramos que sea reciente y que no se haya usado antes.

import os
import sys
import ssl
import json
import time
import sqlite3
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from cryptography.fernet import Fernet, InvalidToken

DB = "registry.db"
API_KEY = os.getenv("REGISTRY_API_KEY", "") # Clave que comparte la central con nosotros
TTL_TOKEN = 60 # Segundos que vale un token

usados = {} # token -> hora a la que caduca, para no aceptar el mismo token dos veces
lock_usados = threading.Lock()


def crear_tabla():
    # Una fila por WS registrada. Si la tabla ya existe no hace nada
    con = sqlite3.connect(DB)
    con.execute("""CREATE TABLE IF NOT EXISTS stations (
                       id TEXT PRIMARY KEY,
                       ubicacion TEXT NOT NULL,
                       credencial TEXT NOT NULL)""")
    con.commit()
    con.close()


def alta_ws(id_ws, ubicacion, credencial):
    # Si la WS ya estaba se sobrescribe 
    con = sqlite3.connect(DB)
    con.execute("INSERT OR REPLACE INTO stations VALUES (?, ?, ?)",
                (id_ws, ubicacion, credencial))
    con.commit()
    con.close()


def baja_ws(id_ws):
    # Devuelve True si la WS estaba y se ha borrado
    con = sqlite3.connect(DB)
    borradas = con.execute("DELETE FROM stations WHERE id = ?", (id_ws,)).rowcount
    con.commit()
    con.close()
    return borradas > 0

# Devuelve la WS sin la credencial , o None si no esta registrada
def consultar_ws(id_ws):
    con = sqlite3.connect(DB)
    fila = con.execute("SELECT id, ubicacion FROM stations WHERE id = ?",
                       (id_ws,)).fetchone()
    con.close()
    if fila is None:
        return None
    return {"id": fila[0], "ubicacion": fila[1]}


def credencial_ws(id_ws):
    con = sqlite3.connect(DB)
    fila = con.execute("SELECT credencial FROM stations WHERE id = ?", (id_ws,)).fetchone()
    con.close()
    if fila is None:
        return None
    return fila[0]


def comprobar_token(id_ws, token):
    # Devuelve None si el token vale, y si no el motivo
    credencial = credencial_ws(id_ws)
    if credencial is None:
        return "Estacion no registrada"
    try:
        # ttl hace que falle si el token tiene mas de 60 segundos
        contenido = Fernet(credencial.encode()).decrypt(token.encode(), ttl=TTL_TOKEN).decode()
    except (InvalidToken, ValueError):
        return "Credenciales invalidas o caducadas"
    # Dentro va el id, asi el token de WS1 no vale para WS2
    if contenido != id_ws:
        return "El token no es de esta estacion"
    ahora = time.time()
    with lock_usados:
        # Quitamos los que ya han caducado para que no crezca siempre
        for t in list(usados):
            if usados[t] < ahora:
                del usados[t]
        if token in usados:
            return "Token ya utilizado"
        usados[token] = ahora + TTL_TOKEN
    return None


def listar_ws():
    con = sqlite3.connect(DB)
    filas = con.execute("SELECT id, ubicacion FROM stations ORDER BY id").fetchall()
    con.close()
    return [{"id": f[0], "ubicacion": f[1]} for f in filas]


class Manejador(BaseHTTPRequestHandler):

    def responder(self, codigo, datos):
        # Todas las respuestas van en json
        cuerpo = json.dumps(datos).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def id_de_la_ruta(self):
        # /api/ws/WS1 -> WS1, si la ruta no es esa devuelve None
        partes = self.path.strip("/").split("/")
        if len(partes) == 3 and partes[0] == "api" and partes[1] == "ws":
            return partes[2]
        return None

    def leer_cuerpo(self):
        largo = int(self.headers.get("Content-Length", 0))
        try:
            return json.loads(self.rfile.read(largo) or b"{}")
        except ValueError:
            return None

    def es_central(self):
        # La central se identifica con la clave en la cabecera X-API-Key. Si no hay clave puesta no se pide
        return API_KEY == "" or self.headers.get("X-API-Key") == API_KEY

    def token_ws(self):
        # La WS manda el token en la cabecera "Authorization: Bearer <token>"
        cabecera = self.headers.get("Authorization", "")
        if not cabecera.startswith("Bearer "):
            return ""
        return cabecera[7:].strip()

    def do_GET(self):
        if self.path.strip("/") == "api/ws":
            if not self.es_central():
                return self.responder(401, {"error": "Clave de API incorrecta"})
            return self.responder(200, listar_ws())
        id_ws = self.id_de_la_ruta()
        if id_ws is None:
            return self.responder(404, {"error": "no encontrado"})
        ws = consultar_ws(id_ws)
        if ws is None:
            return self.responder(404, {"error": "Estacion no registrada"})
        self.responder(200, ws)

    def do_PUT(self):
        id_ws = self.id_de_la_ruta()
        if id_ws is None:
            return self.responder(404, {"error": "no encontrado"})
        cuerpo = self.leer_cuerpo()
        if cuerpo is None:
            return self.responder(400, {"error": "JSON mal formado"})
        ubicacion = str(cuerpo.get("ubicacion", "")).strip()
        # El # es el separador de los mensajes por sockets, no puede ir en el id ni en la ubicacion
        if not ubicacion or "#" in id_ws or "#" in ubicacion:
            return self.responder(400, {"error": "Falta la ubicacion o lleva #"})
        if consultar_ws(id_ws) is not None:
            return self.responder(409, {"error": f"La estacion {id_ws} ya esta registrada"})
        # La credencial es una clave Fernet aleatoria, con ella la WS se autenticara en la central
        credencial = Fernet.generate_key().decode()
        alta_ws(id_ws, ubicacion, credencial)
        print(f"[REGISTRY] Alta de {id_ws} ({ubicacion}) desde {self.client_address[0]}")
        self.responder(201, {"id": id_ws, "ubicacion": ubicacion, "credencial": credencial})

    def do_DELETE(self):
        id_ws = self.id_de_la_ruta()
        if id_ws is None:
            return self.responder(404, {"error": "no encontrado"})
        if consultar_ws(id_ws) is None:
            return self.responder(404, {"error": "Estacion no registrada"})
        # Solo la puede dar de baja la propia WS o la central, si no cualquiera podria borrar estaciones
        if not (API_KEY and self.headers.get("X-API-Key") == API_KEY):
            motivo = comprobar_token(id_ws, self.token_ws())
            if motivo is not None:
                print(f"[REGISTRY] Baja de {id_ws} denegada: {motivo}")
                return self.responder(401, {"error": motivo})
        baja_ws(id_ws)
        print(f"[REGISTRY] Baja de {id_ws} desde {self.client_address[0]}")
        self.responder(200, {"ok": True})

    def do_POST(self):
        # POST /api/auth {id, token, clave}: la central nos pasa el token que le ha mandado la WS y la clave
        # de cifrado que ha generado para ella. Si el token vale le devolvemos la clave cifrada con la
        # credencial de la WS, asi la central se la puede mandar por el socket y solo la WS la puede leer
        if self.path.strip("/") != "api/auth":
            return self.responder(404, {"error": "no encontrado"})
        if not self.es_central():
            print(f"[REGISTRY] /api/auth sin la clave de la central desde {self.client_address[0]}")
            return self.responder(401, {"error": "Clave de API incorrecta"})
        cuerpo = self.leer_cuerpo() or {}
        id_ws = str(cuerpo.get("id", ""))
        motivo = comprobar_token(id_ws, str(cuerpo.get("token", "")))
        if motivo is not None:
            print(f"[REGISTRY] Autenticacion de {id_ws} fallida: {motivo}")
            codigo = 404 if motivo == "Estacion no registrada" else 401
            return self.responder(codigo, {"error": motivo})
        respuesta = {"id": id_ws, "ubicacion": consultar_ws(id_ws)["ubicacion"]}
        if cuerpo.get("clave"):
            credencial = credencial_ws(id_ws)
            respuesta["clave_cifrada"] = Fernet(credencial.encode()).encrypt(str(cuerpo["clave"]).encode()).decode()
        print(f"[REGISTRY] {id_ws} autenticada")
        self.responder(200, respuesta)

    def log_message(self, *args):
        # Sin esto saca una linea por cada peticion
        pass


def argumento(nombre, por_defecto):
    # --db x -> x, si no esta el por defecto
    if nombre in sys.argv:
        return sys.argv[sys.argv.index(nombre) + 1]
    return por_defecto


def main():
    global DB
    if len(sys.argv) < 2:
        print("Uso: python WM_Registry.py <puerto> [--db registry.db] [--cert registry.crt --key registry.key]")
        sys.exit(1)
    puerto = int(sys.argv[1])
    DB = argumento("--db", DB)
    cert = argumento("--cert", os.getenv("TLS_CERT"))
    key = argumento("--key", os.getenv("TLS_KEY"))
    if API_KEY == "":
        print("[REGISTRY] AVISO: sin REGISTRY_API_KEY cualquiera puede usar /api/auth y ver la lista")
    crear_tabla()
    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), Manejador)
    if cert and key:
        # Envolvemos el socket del servidor con TLS, a partir de aqui todo va cifrado (HTTPS)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(cert, key)
        servidor.socket = ctx.wrap_socket(servidor.socket, server_side=True)
        print(f"[REGISTRY] escuchando en https://0.0.0.0:{puerto}, BD en {DB}")
    else:
        # En Railway el HTTPS lo pone su proxy, por eso dejamos arrancar sin certificado
        print(f"[REGISTRY] AVISO: sin certificado va en HTTP, solo vale detras del proxy de Railway")
        print(f"[REGISTRY] escuchando en http://0.0.0.0:{puerto}, BD en {DB}")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("[REGISTRY] apagado")


if __name__ == "__main__":
    main()
