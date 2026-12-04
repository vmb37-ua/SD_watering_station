# WM_Registry - Release 2
# API REST para dar de alta / baja las WS. Va por HTTPS.
# Uso: python WM_Registry.py <puerto> [--db registry.db]
#
# Rutas que hay que hacer:
#   PUT    /ws/<id>   -> alta de la WS (id + ubicacion), devuelve las credenciales
#   GET    /ws/<id>   -> consultar si la WS esta registrada
#   DELETE /ws/<id>   -> baja de la WS

import sys
import sqlite3

DB = "registry.db"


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
    # TODO: borrar la WS de la BD
    pass

# Devuelve la WS sin la credencial , o None si no esta registrada
def consultar_ws(id_ws):
    con = sqlite3.connect(DB)
    fila = con.execute("SELECT id, ubicacion FROM stations WHERE id = ?",
                       (id_ws,)).fetchone()
    con.close()
    if fila is None:
        return None
    return {"id": fila[0], "ubicacion": fila[1]}


def main():
    if len(sys.argv) < 2:
        print("Uso: python WM_Registry.py <puerto> [--db registry.db]")
        sys.exit(1)
    puerto = int(sys.argv[1])
    crear_tabla()
    # TODO: levantar el servidor HTTPS con el certificado
    print(f"[REGISTRY] escuchando en el puerto {puerto}")


if __name__ == "__main__":
    main()
