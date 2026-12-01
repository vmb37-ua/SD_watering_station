#!/bin/sh
# Genera un certificado autofirmado para probar el HTTPS en local
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout certs/registry.key -out certs/registry.crt \
    -subj "/CN=wm-registry"
