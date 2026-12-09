# WM_W (Weather Control Office) - Release 2
# Cada 4 segundos mira el tiempo de la ciudad de cada WS en OpenWeather.
# Si hace menos de 0 grados o llueve avisa a la central por API_Central,
# y cuando vuelve el buen tiempo avisa de que se acabo la alerta.
# Uso: python WM_W.py <url_api_central>
# La API key de OpenWeather va en la variable OPENWEATHER_API_KEY

import json
import os
import sys
import time
from urllib.parse import quote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

FICHERO_CIUDADES = "ciudades.txt"
URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
CADA_SEGUNDOS = 4
lineas_malas = set()  # para no avisar de la misma linea cada 4 s


def leer_ciudades():
    # Devuelve {id_ws: (ciudad, pais)}. Se lee en cada vuelta para poder cambiarlo en caliente
    ciudades = {}
    try:
        with open(FICHERO_CIUDADES, encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if not linea or linea.startswith("#"):
                    continue
                partes = [p.strip() for p in linea.split(",")]
                if len(partes) != 3 or not all(partes):
                    if linea not in lineas_malas:
                        print(f"Linea mal en {FICHERO_CIUDADES}: {linea}")
                        lineas_malas.add(linea)
                    continue
                ciudades[partes[0]] = (partes[1], partes[2])
    except FileNotFoundError:
        print(f"No existe {FICHERO_CIUDADES}")
    return ciudades


def consultar_clima(ciudad, pais, api_key):
    # Pide el tiempo actual a OpenWeather. Devuelve el parte o None si falla
    url = URL_OPENWEATHER + "?q=" + quote(f"{ciudad},{pais}") + "&units=metric&lang=es&appid=" + api_key
    try:
        with urlopen(url, timeout=3) as r:
            datos = json.loads(r.read())
    except HTTPError as e:
        # 401 = key mal (o aun sin activar), 404 = no existe la ciudad
        print(f"OpenWeather da error {e.code} con {ciudad}")
        return None
    except (URLError, OSError, ValueError) as e:
        print(f"No se puede hablar con OpenWeather: {e}")
        return None

    temperatura = datos["main"]["temp"]
    tiempo = datos["weather"][0]
    llueve = tiempo["main"] in ("Rain", "Drizzle", "Thunderstorm", "Snow")

    motivo = None
    if temperatura < 0:
        motivo = f"Helada ({temperatura} grados)"
    elif llueve:
        motivo = f"Lluvia ({tiempo['description']})"

    return {"ciudad": ciudad, "temperatura": temperatura, "descripcion": tiempo["description"],
            "alerta": motivo is not None, "motivo": motivo}


def avisar_central(url_central, id_ws, parte, clave_central):
    # PUT /api/clima/<id_ws> con el parte. Devuelve True si la central lo ha cogido
    url = url_central.rstrip("/") + "/api/clima/" + quote(id_ws)
    peticion = Request(url, data=json.dumps(parte).encode(), method="PUT")
    peticion.add_header("Content-Type", "application/json")
    if clave_central:
        peticion.add_header("X-API-Key", clave_central)
    try:
        with urlopen(peticion, timeout=3):
            return True
    except HTTPError as e:
        # 401 = clave de WM_W mal, 404 = la central no conoce esa WS
        print(f"La central da error {e.code} con {id_ws}: {e.read().decode(errors='replace')}")
    except (URLError, OSError) as e:
        print(f"No se puede hablar con la central: {e}")
    return False


def menu():
    # TODO: opcion para cambiar la ciudad de una WS sin reiniciar
    pass


def main():
    if len(sys.argv) < 2:
        print("Uso: python WM_W.py <url_api_central>")
        sys.exit(1)
    url_central = sys.argv[1]
    api_key = os.environ.get("OPENWEATHER_API_KEY", "")
    if not api_key:
        print("Falta la variable OPENWEATHER_API_KEY")
        sys.exit(1)
    # clave para que la central sepa que somos WM_W (la misma que WEATHER_API_KEY de la central)
    clave_central = os.environ.get("WEATHER_API_KEY", "")
    antes = {}
    avisado = {}  # id_ws -> (ciudad, alerta) de lo ultimo que se le dijo a la central
    while True:
        ciudades = leer_ciudades()
        # solo lo enseño si ha cambiado algo, si no cada 4 s llena la pantalla
        if ciudades != antes:
            print("Ciudades vigiladas:")
            for id_ws, (ciudad, pais) in ciudades.items():
                print(f"  {id_ws} -> {ciudad} ({pais})")
            antes = ciudades
        for id_ws, (ciudad, pais) in ciudades.items():
            parte = consultar_clima(ciudad, pais, api_key)
            if not parte:
                continue
            # solo se avisa si cambia la alerta (o la ciudad), no cada 4 s
            if avisado.get(id_ws) == (ciudad, parte["alerta"]):
                continue
            if avisar_central(url_central, id_ws, parte, clave_central):
                avisado[id_ws] = (ciudad, parte["alerta"])
                if parte["alerta"]:
                    print(f"ALERTA en {id_ws} ({ciudad}): {parte['motivo']}")
                else:
                    print(f"{id_ws} ({ciudad}): buen tiempo, {parte['temperatura']} grados")
        time.sleep(CADA_SEGUNDOS)


if __name__ == "__main__":
    main()
