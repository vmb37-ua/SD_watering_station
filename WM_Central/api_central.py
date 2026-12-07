import json, os, threading, time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "")


def arrancar_api(coord, puerto):

    estado = coord.estado

    class Manejador(BaseHTTPRequestHandler):

        def _responder(self, codigo, cuerpo):
            datos = json.dumps(cuerpo, ensure_ascii=False).encode()
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(datos)))
            # Vamos a aceptar cualquier origen en caso de que el front esté en otra dirección o puerto
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(datos)

        def _ip(self):
            # Cmo Railway usa un proxy, tenemos que averiguar en la cabecera el cliente original
            return self.headers.get("X-Forwarded-For", self.client_address[0]).split(",")[0].strip()

        def _cuerpo(self):
            try:
                # Lee el cuerpo del mensaje de rfile
                return json.loads(self.rfile.read(int(self.headers.get("Content-Length",0))) or b"{}")
            except ValueError:
                return None

        def _permitido(self, clave, quien):
            if not clave or self.headers.get("X-API-Key") == clave:
                return True
            # Si la clave no es la correcta, respondemos al cliente
            estado.auditar("API_DENEGADA", f"{self.command} {self.path} con clave incorrecta", quien=quien, ip=self._ip(), nivel="WARN")
            self._responder(401, {"error": "Clave de API incorrecta"})
            return False

        def ruta(self):
            url = urlparse(self.path)
            return [p for p in url.path.split("/") if p], parse_qs(url.query)

        # Respondemos con las cabeceras que hemos establecido para la comunicación
        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key")
            self.end_headers()


        def do_GET(self):
            ruta, query = self.ruta()
            if ruta in ([], ["api"]):
                return self._responder(200, {"servicio": "API_Central", "recursos": ["/api/estado", "/api/estaciones", "/api/operarios","/api/riegos", "/api/clima", "/api/auditoria"]})
            
            if ruta[0] != "api" or len(ruta) < 2:
                return self._responder(404, {"error": "no encontrado"})
            
            recurso = ruta[1]

            # GET /api/estado
            if recurso == "estado" and len(ruta) == 2:
                self._responder(200, {"estaciones": estado.instantanea(), "eventos": list(estado.mensajes)[-60:][::-1],"operadores": estado.operarios(), "riegos": riegos_en_curso(), "historial": estado.riegos(10),"auditoria": estado.auditoria(30), "hora": time.strftime("%H:%M:%S")})

            # GET /api/estaciones
            elif recurso == "estaciones" and len(ruta) == 2:
                self._responder(200, estado.instantanea())

            # GET /api/estaciones/{id}
            elif recurso == "estaciones" and len(ruta) == 3:
                est = estado.estaciones.get(ruta[2])
                if est is None:
                    return self._responder(404, {"error": f"La estación {ruta[2]} no existe"})
                self._responder(200, est.convertir_a_diccionario())

            # GET /api/operarios
            elif recurso == "operarios" and len(ruta) == 2:
                self._responder(200, estado.operarios())

            # GET /api/riegos
            elif recurso == "riegos" and len(ruta) == 2:
                self._responder(200, {"en_curso": riegos_en_curso(), "historial": estado.riegos(20)})

            # GET /api/clima
            elif recurso == "clima" and len(ruta) == 2:
                self._responder(200, [{"ws_id": e.id, **e.clima} for e in estado.estaciones.values() if e.clima])

            # GET /api/auditoria
            # Enviamos 100 líneas de logs de auditoría enviados por "quien" de la acción "accion"
            elif recurso == "auditoria" and len(ruta) == 2:
                try:
                    n = min(int(query.get("n", ["100"])[0]), 1000)
                except ValueError:
                    n = 100
                self._responder(200, estado.auditoria(n, query.get("accion", [None])[0], query.get("quien", [None])[0]))
            else:
                self._responder(404, {"error": "no encontrado"})

        def do_POST(self):
            ruta, _ = self.ruta()
            cuerpo = self._cuerpo()
            if cuerpo is None:
                return self._responder(400, {"error": "JSON inválido"})

            # POST /api/orden
            if ruta == ["api", "orden"]:
                if not self._permitido(ADMIN_TOKEN, "PANEL"):
                    return
                error = coord.orden(cuerpo.get("accion"), cuerpo.get("ws_id"), cuerpo.get("duracion", 30), self._ip())

            # POST /api/opersrios
            elif ruta == ["api", "operarios"]:
                if not self._permitido(ADMIN_TOKEN, "PANEL"):
                    return
                error = alta_operario(cuerpo.get("id"), cuerpo.get("nombre"), self._ip())

            else:
                return self._responder(404, {"error": "no encontrado"})
            self._responder(400 if error else 200, {"error": error} if error else {"ok": True})

        def do_PUT(self):
            ruta, _ = self.ruta()
            cuerpo = self._cuerpo()

            if cuerpo is None:
                return self._responder(400, {"error": "JSON inválido"})

            # PUT /api/clima
            if len(ruta) == 3 and ruta[:2] == ["api", "clima"]:
                if not self._permitido(WEATHER_API_KEY, "WM_W"):
                    return
                error = coord.clima(ruta[2], cuerpo, self._ip())
                return self._responder(404 if error else 200, {"error": error} if error else {"ok": True})

            if not self._permitido(ADMIN_TOKEN, "PANEL"):
                return

            # PUT /api/estaciones/{id}/bloqueo
            if len(ruta) == 4 and ruta[:2] == ["api", "estaciones"] and ruta[3] == "bloqueo":
                error = coord.orden("BLOCK", ruta[2], ip=self._ip())

            # PUT /api/operaios/{id}
            elif len(ruta) == 3 and ruta[:2] == ["api", "operarios"]:
                error = alta_operario(ruta[2], cuerpo.get("nombre"), self._ip())

            else:
                return self._responder(404, {"error": "no encontrado"})
            self._responder(400 if error else 200, {"error": error} if error else {"ok": True})

        def do_DELETE(self):
            ruta, _ = self.ruta()

            # DELETE /api/clima/{id} (WM_W para dejar de vigilar una estación y olvidar el parte)
            if len(ruta) == 3 and ruta[:2] == ["api", "clima"]:
                if not self._permitido(WEATHER_API_KEY, "WM_W"):
                    return
                error = coord.clima(ruta[2], None, self._ip())
                return self._responder(404 if error else 200, {"error": error} if error else {"ok": True})
            
            if not self._permitido(ADMIN_TOKEN, "PANEL"):
                return

            # DELETE /api/estaciones/{id}/clave
            if len(ruta) == 4 and ruta[:2] == ["api", "estaciones"] and ruta[3] == "clave":
                error = coord.revocar(ruta[2], "PANEL", self._ip())

            # DELETE /api/estaciones/{id}/bloqueo
            elif len(ruta) == 4 and ruta[:2] == ["api", "estaciones"] and ruta[3] == "bloqueo":
                error = coord.orden("UNBLOCK", ruta[2], ip=self._ip())

            # DELETE /api/operarios/{id}
            elif len(ruta) == 3 and ruta[:2] == ["api", "operarios"]:
                error = None if estado.baja_operario(ruta[2]) else f"El operario {ruta[2]} no existe"
                if not error:
                    estado.auditar("OPERARIO_BAJA", f"Baja del operario {ruta[2]}", quien="PANEL", ip=self._ip())

            else:
                return self._responder(404, {"error": "no encontrado"})
            self._responder(400 if error else 200, {"error": error} if error else {"ok": True})

        # Este override de la funcion de BaseHTTPRequestHandler lo hacemos para que no imprima muchísimas líneas en el front
        def log_message(self, *args):
            pass  

    def alta_operario(id, nombre, ip):
        id = str(id or "").strip()
        if not id:
            return "Falta el id del operario"
        
        nombre = str(nombre or "").strip() or id
        estado.alta_operario(id, nombre)
        estado.auditar("OPERARIO_ALTA", f"Alta del operario {id} ({nombre})", quien="PANEL", ip=ip)
        return None

    def riegos_en_curso():
        lista = []
        for e in list(estado.estaciones.values()):
            s = e.sesion
            if s:
                lista.append({"ws_id": e.id, "request_id": s["request_id"], "operador": s["operator_id"], "estado": s["estado"],
                              "duracion": s["duracion"], "transcurrido": s["transcurrido"], "caudal": s["caudal"], "volumen": s["volumen"]})
        return lista

    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), Manejador)
    threading.Thread(target=servidor.serve_forever, daemon=True).start()
    estado.log(f"API_Central escuchando en http://0.0.0.0:{puerto}")
