import hashlib, json, ssl, urllib.request, urllib.error
# Vamos a usar esta libreria fernet para los cifrados AES-128 CBC y HMAC-SHA256 para la verificación
from cryptography.fernet import Fernet, InvalidToken


def generar_clave():
    return Fernet.generate_key().decode()

def clave_hash(clave):
    # Para ensenar en el panel que clave tiene una WS enseñando su hash
    if not clave:
        return None
    return hashlib.sha256(clave.encode()).hexdigest()[:12]

def cifrar_texto(clave, texto):
    return Fernet(clave.encode()).encrypt(texto.encode()).decode()

def descifrar_texto(clave, token):
    # Devuelve None si el token no es de esta clave
    try:
        return Fernet(clave.encode()).decrypt(token.encode()).decode()
    except (InvalidToken, ValueError, TypeError, AttributeError):
        return None

def sobre(ws_id, clave, mensaje):
    # El id va plano para poder saber con que clave descifrar
    return {"ws_id": ws_id, "data": cifrar_texto(clave, json.dumps(mensaje))}

def abrir_sobre(clave, sobre):
    texto = descifrar_texto(clave, sobre.get("data", ""))
    if texto is None:
        return None
    return json.loads(texto)


class ClienteRegistry:

    # Llamadas de central a la api de MW_Registry
    def __init__(self, url, api_key="", ca=None):
        self.url = url.rstrip("/") if url else ""
        self.api_key = api_key
        # tenemos que especificar el CA si es un certificado autofirmado para la ssl
        self.ctx = ssl.create_default_context(cafile=ca) if ca else ssl.create_default_context()

    def _peticion(self, metodo, ruta, cuerpo=None):
        datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
        req = urllib.request.Request(self.url + ruta, data=datos, method=metodo, headers={"Content-Type": "application/json", "X-API-Key": self.api_key})
        # Mandamos la petición y recuperamos la respuesta
        try:
            with urllib.request.urlopen(req, timeout=5, context=self.ctx if self.url.startswith("https") else None) as r:
                return r.status, json.loads(r.read() or b"{}")
        # Si hay error vamos a devolverlo tambien
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read() or b"{}")
            except ValueError:
                return e.code, {"error": str(e)}

    def autenticar(self, estacion, token, clave):
        # Devuelve (datos, None) si va bien o (None, motivo) si no
        if not self.url:
            return None, "CENTRAL no tiene configurado el Registry"
        try:
            codigo, datos = self._peticion("POST", "/api/auth", {"id": estacion, "token": token, "clave": clave})
        except (OSError, ValueError) as e:
            return None, f"Registry no disponible ({e})"
        
        if codigo != 200:
            return None, datos.get("error", f"Error {codigo} del Registry")
        return datos, None

    def listar(self):
        # Lista de estaciones registradas
        if not self.url:
            return None
        try:
            codigo, datos = self._peticion("GET", "/api/ws")
        except (OSError, ValueError):
            return None
        return datos if codigo == 200 else None
