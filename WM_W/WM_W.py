# WM_W (Weather Control Office) - Release 2
# Cada 4 segundos mira el tiempo de la ciudad de cada WS en OpenWeather.
# Si hace menos de 0 grados o llueve avisa a la central por API_Central,
# y cuando vuelve el buen tiempo avisa de que se acabo la alerta.
# Uso: python WM_W.py <url_api_central>
# La API key de OpenWeather va en la variable OPENWEATHER_API_KEY

import os
import sys
import time

FICHERO_CIUDADES = "ciudades.txt"
CADA_SEGUNDOS = 4


def leer_ciudades():
    # TODO: leer ciudades.txt -> {id_ws: ciudad}
    return {}


def consultar_clima(ciudad, api_key):
    # TODO: pedir "Current weather data" y sacar main.temp y si llueve
    pass


def avisar_central(url_central, id_ws, alerta):
    # TODO: PUT a API_Central con la alerta (o su cancelacion)
    pass


def menu():
    # TODO: opcion para cambiar la ciudad de una WS sin reiniciar
    pass


def main():
    if len(sys.argv) < 2:
        print("Uso: python WM_W.py <url_api_central>")
        sys.exit(1)
    url_central = sys.argv[1]
    api_key = os.environ.get("OPENWEATHER_API_KEY", "")
    while True:
        ciudades = leer_ciudades()
        # TODO: consultar cada ciudad y avisar si cambia la alerta
        time.sleep(CADA_SEGUNDOS)


if __name__ == "__main__":
    main()
