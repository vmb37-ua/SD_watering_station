// WM_Front: pagina web publica con el panel de CENTRAL
// Sirve public/index.html y pasa las peticiones /api/* a API_Central (asi el navegador no tiene problemas de CORS
// y la URL de la central no hace falta ponerla en la pagina). Solo usa modulos de Node, sin npm install.
const http = require("http");
const https = require("https");
const fs = require("fs");
const path = require("path");

const PUERTO = process.env.PORT || 3000;
const API_CENTRAL = new URL(process.env.API_CENTRAL || "http://localhost:8080");
const INDEX = path.join(__dirname, "public", "index.html");

function proxy(req, res) {
  const cliente = API_CENTRAL.protocol === "https:" ? https : http;
  const ip = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  const cabeceras = { "Content-Type": req.headers["content-type"] || "application/json", "X-Forwarded-For": ip };
  if (req.headers["x-api-key"]) cabeceras["X-API-Key"] = req.headers["x-api-key"];
  // Sin Content-Length Node manda el cuerpo "chunked" y el servidor de python de la central no lo entiende
  cabeceras["Content-Length"] = req.headers["content-length"] || 0;
  const peticion = cliente.request(new URL(req.url, API_CENTRAL), { method: req.method, headers: cabeceras, timeout: 5000 }, (r) => {
    res.writeHead(r.statusCode, { "Content-Type": r.headers["content-type"] || "application/json" });
    r.pipe(res);
  });
  peticion.on("timeout", () => peticion.destroy(new Error("timeout")));
  peticion.on("error", (e) => {
    if (!res.headersSent) res.writeHead(502, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: `API_Central no responde (${e.message})` }));
  });
  req.pipe(peticion);
}

http.createServer((req, res) => {
  if (req.url.startsWith("/api/")) return proxy(req, res);
  if (req.method === "GET" && (req.url === "/" || req.url === "/index.html")) {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    return fs.createReadStream(INDEX).pipe(res);
  }
  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("no encontrado");
}).listen(PUERTO, () => console.log(`WM_Front en http://0.0.0.0:${PUERTO} -> API_Central ${API_CENTRAL.href}`));
