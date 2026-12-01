FROM node:22-alpine
WORKDIR /app

LABEL name="front"

COPY . .

ENV PORT=3000
EXPOSE 3000

CMD ["node", "server.js"]
