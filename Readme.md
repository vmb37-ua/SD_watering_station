# SD_watering_station

Victor Mingorance Boix
Bruno Cámara Moral

## WM_W (Weather Control Office)

Mira el tiempo de la ciudad de cada WS en OpenWeather y avisa a la central (API_Central) si hiela o llueve.

1. Copiar `WM_W/.env.ejemplo` a `WM_W/.env` y poner:
   - `OPENWEATHER_API_KEY`: la key de openweathermap.org
   - `WEATHER_API_KEY`: la misma que tiene la central en Railway
2. Las ciudades van en `WM_W/ciudades.txt`, una por linea: `WS1,Alicante,ES`.
   Se puede cambiar el fichero o usar el menu con WM_W en marcha, no hace falta reiniciar.
3. Arrancar:

```
cd WM_W
docker compose build
docker compose run --rm weather
```

Para usar otra central: `CENTRAL_API=http://<ip>:8080 docker compose run --rm weather`.
Sin docker: `python WM_W.py <url_api_central> [fichero_ciudades]`.

OpenWeather gratis deja 60 consultas por minuto y se pregunta cada 4 s por ciudad, asi que como mucho 4 ciudades.
