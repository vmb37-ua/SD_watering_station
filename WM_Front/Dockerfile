FROM node:22-alpine
WORKDIR /app

LABEL name="front"

COPY . .

ENV PORT=3000
EXPOSE 3000

# API_CENTRAL es la URL de API_Central, p. ej. https://wm-central-production.up.railway.app
CMD ["node", "server.js"]
