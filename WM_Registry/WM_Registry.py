# WM_Registry - Release 2
# API REST para dar de alta / baja las WS. Va por HTTPS.
# Uso: python WM_Registry.py <puerto> [--db registry.db]
#
# Rutas que hay que hacer:
#   PUT    /ws/<id>   -> alta de la WS (id + ubicacion), devuelve las credenciales
#   GET    /ws/<id>   -> consultar si la WS esta registrada
#   DELETE /ws/<id>   -> baja de la WS

import sys


def alta_ws(id_ws, ubicacion):
    # TODO: guardar en la BD y generar las credenciales
    pass


def baja_ws(id_ws):
    # TODO: borrar la WS de la BD
    pass


def consultar_ws(id_ws):
    # TODO: devolver los datos de la WS
    pass


def main():
    if len(sys.argv) < 2:
        print("Uso: python WM_Registry.py <puerto> [--db registry.db]")
        sys.exit(1)
    puerto = int(sys.argv[1])
    # TODO: levantar el servidor HTTPS con el certificado
    print(f"[REGISTRY] escuchando en el puerto {puerto}")


if __name__ == "__main__":
    main()
