# Seguridad de la central - Release 2
# - Comprobar las credenciales que da WM_Registry
# - Clave de cifrado simetrico unica por WS (y poder revocarla)
# - Log de auditoria: fecha, quien/IP, accion y detalles


def autenticar_ws(id_ws, credenciales):
    # TODO
    pass


def generar_clave_ws(id_ws):
    # TODO: clave simetrica unica para esa WS
    pass


def revocar_clave(id_ws):
    # TODO: borrar la clave y dejar la WS fuera de servicio
    pass


def cifrar(clave, mensaje):
    # TODO
    pass


def descifrar(clave, mensaje):
    # TODO
    pass


def auditoria(ip, accion, detalles):
    # TODO: escribir una linea en el log con fecha y hora
    pass
