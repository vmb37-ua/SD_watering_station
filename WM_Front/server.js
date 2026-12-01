// WM_Front - Release 2
// Servidor web que sirve public/index.html y le pasa los datos de API_Central
// La URL de API_Central va en la variable API_CENTRAL

const http = require("http");

const PORT = process.env.PORT || 3000;
const API_CENTRAL = process.env.API_CENTRAL || "http://localhost:8080";

// TODO: servir public/index.html y reenviar las peticiones /api/* a API_CENTRAL
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("WM_Front sin hacer");
});

server.listen(PORT, () => console.log(`[FRONT] en el puerto ${PORT}, API_Central = ${API_CENTRAL}`));
