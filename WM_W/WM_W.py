# WM_W (Weather Control Office) - Release 2
# Cada 4 segundos mira el tiempo de la ciudad de cada WS en OpenWeather.
# Si hace menos de 0 grados o llueve avisa a la central por API_Central,
# y cuando vuelve el buen tiempo avisa de que se acabo la alerta.
# Uso: python WM_W.py <url_api_central> [fichero_ciudades]
# La API key de OpenWeather va en la variable OPENWEATHER_API_KEY
# y la clave para la central en WEATHER_API_KEY (las dos en el .env)

import json
import os
import sys
import threading
import time
from urllib.parse import quote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

FICHERO_CIUDADES = "ciudades.txt"
URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
CADA_SEGUNDOS = 4
# aunque no cambie nada se repite el parte cada minuto, por si la central se ha reiniciado y lo ha perdido
REPETIR_SEGUNDOS = 60
SIN_CLIMA = "Imposible acceder al clima. Conexión con OpenWeather no disponible."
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
    # PUT /api/clima/<id_ws> con el parte, o DELETE si parte es None (ya no se vigila esa WS)
    # Devuelve True si la central lo ha cogido
    url = url_central.rstrip("/") + "/api/clima/" + quote(id_ws)
    if parte is None:
        peticion = Request(url, method="DELETE")
    else:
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


def guardar_ciudades(ciudades):
    # Se escribe en otro fichero y luego se cambia de nombre, asi el main nunca lee uno a medias
    with open(FICHERO_CIUDADES + ".tmp", "w", encoding="utf-8") as f:
        f.write("# <ID_WS>,<ciudad>,<pais>  (se puede cambiar con WM_W en marcha)\n")
        for id_ws, (ciudad, pais) in ciudades.items():
            f.write(f"{id_ws},{ciudad},{pais}\n")
    os.replace(FICHERO_CIUDADES + ".tmp", FICHERO_CIUDADES)


def menu(api_key):
    # Va en un hilo aparte. Solo toca el fichero, el main lo vuelve a leer en la siguiente vuelta
    while True:
        print("\n--- MENU WM_W ---")
        print("1. Poner o cambiar la ciudad de una WS")
        print("2. Dejar de vigilar una WS")
        print("3. Ver ciudades")
        try:
            opcion = input().strip()
        except EOFError:
            # Sin teclado (docker sin -it) se puede seguir cambiando ciudades.txt a mano
            print("Sin teclado, el menu no funciona (se puede editar ciudades.txt)")
            return
        ciudades = leer_ciudades()
        if opcion == "1":
            id_ws = input("ID de la WS: ").strip()
            ciudad = input("Ciudad: ").strip()
            pais = input("Codigo del pais (ES, FR...): ").strip().upper()
            if not id_ws or not ciudad or not pais or "," in id_ws + ciudad + pais:
                print("Datos mal (sin comas y sin dejar nada vacio)")
                continue
            # antes de guardarla miramos que OpenWeather la conozca
            if consultar_clima(ciudad, pais, api_key) is None:
                print("No se ha cambiado nada")
                continue
            ciudades[id_ws] = (ciudad, pais)
            guardar_ciudades(ciudades)
            print(f"{id_ws} -> {ciudad} ({pais}) guardado")
        elif opcion == "2":
            id_ws = input("ID de la WS: ").strip()
            if id_ws not in ciudades:
                print("Esa WS no se esta vigilando")
                continue
            del ciudades[id_ws]
            guardar_ciudades(ciudades)
            print(f"{id_ws} quitada")
        elif opcion == "3":
            for id_ws, (ciudad, pais) in ciudades.items():
                print(f"  {id_ws} -> {ciudad} ({pais})")
        else:
            print("Opcion no valida")


def main():
    global FICHERO_CIUDADES
    if len(sys.argv) < 2:
        print("Uso: python WM_W.py <url_api_central> [fichero_ciudades]")
        sys.exit(1)
    url_central = sys.argv[1]
    if not url_central.startswith(("http://", "https://")):
        url_central = "http://" + url_central
    # en docker el fichero va en una carpeta compartida para poder cambiarlo desde fuera
    if len(sys.argv) > 2:
        FICHERO_CIUDADES = sys.argv[2]
    api_key = os.environ.get("OPENWEATHER_API_KEY", "")
    if not api_key:
        print("Falta la variable OPENWEATHER_API_KEY")
        sys.exit(1)
    # clave para que la central sepa que somos WM_W (la misma que WEATHER_API_KEY de la central)
    clave_central = os.environ.get("WEATHER_API_KEY", "")
    if not clave_central:
        print("Ojo: sin WEATHER_API_KEY la central no va a aceptar los partes")
    print(f"Central: {url_central}  Fichero: {FICHERO_CIUDADES}")
    threading.Thread(target=menu, args=(api_key,), daemon=True).start()
    antes = {}
    avisado = {}  # id_ws -> (ciudad, alerta, cuando) de lo ultimo que se le dijo a la central
    sin_clima = set()  # WS a las que ya le hemos dicho a la central que OpenWeather no va
    while True:
        ciudades = leer_ciudades()
        # solo lo enseño si ha cambiado algo, si no cada 4 s llena la pantalla
        if ciudades != antes:
            print("Ciudades vigiladas:")
            for id_ws, (ciudad, pais) in ciudades.items():
                print(f"  {id_ws} -> {ciudad} ({pais})")
            antes = ciudades
        # las WS que ya no estan en el fichero: se le dice a la central para que quite su alerta
        for id_ws in list(avisado):
            if id_ws not in ciudades and avisar_central(url_central, id_ws, None, clave_central):
                del avisado[id_ws]
                print(f"{id_ws} ya no se vigila, avisada la central")
        for id_ws, (ciudad, pais) in ciudades.items():
            parte = consultar_clima(ciudad, pais, api_key)
            if not parte:
                # se lo decimos a la central una vez, no cada 4 s
                if id_ws not in sin_clima and avisar_central(url_central, id_ws, {"ciudad": ciudad, "error": SIN_CLIMA}, clave_central):
                    sin_clima.add(id_ws)
                    print(f"{id_ws}: {SIN_CLIMA}")
                continue
            if id_ws in sin_clima:
                # OpenWeather ha vuelto, mandamos el parte ya para que la central quite el aviso
                sin_clima.discard(id_ws)
                avisado.pop(id_ws, None)
                print(f"{id_ws}: OpenWeather vuelve a responder")
            # solo se avisa si cambia la alerta (o la ciudad) o ha pasado un minuto, no cada 4 s
            ultimo = avisado.get(id_ws)
            if ultimo and ultimo[:2] == (ciudad, parte["alerta"]) and time.time() - ultimo[2] < REPETIR_SEGUNDOS:
                continue
            repetido = ultimo is not None and ultimo[:2] == (ciudad, parte["alerta"])
            if avisar_central(url_central, id_ws, parte, clave_central):
                avisado[id_ws] = (ciudad, parte["alerta"], time.time())
                if repetido:
                    continue  # lo mismo de antes, no hace falta sacarlo por pantalla
                if parte["alerta"]:
                    print(f"ALERTA en {id_ws} ({ciudad}): {parte['motivo']}")
                else:
                    print(f"{id_ws} ({ciudad}): buen tiempo, {parte['temperatura']} grados")
        time.sleep(CADA_SEGUNDOS)


if __name__ == "__main__":
    main()
