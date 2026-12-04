#!/bin/sh
# Genera un certificado autofirmado para probar el HTTPS en local
# Uso: ./generar_certificado.sh [ip o nombre del PC del registry]
# El monitor tiene que confiar en certs/registry.crt (--ca)
HOST="${1:-localhost}"
cd "$(dirname "$0")" || exit 1
mkdir -p certs
# Python mira el nombre en subjectAltName, no en el CN, por eso va ahi tambien
case "$HOST" in
    *[!0-9.]*) SAN="DNS:$HOST,DNS:localhost,IP:127.0.0.1" ;;
    *)         SAN="IP:$HOST,DNS:localhost,IP:127.0.0.1" ;;
esac
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout certs/registry.key -out certs/registry.crt \
    -subj "/CN=$HOST" -addext "subjectAltName=$SAN"
chmod 600 certs/registry.key
echo "Creados certs/registry.crt y certs/registry.key para $HOST"
