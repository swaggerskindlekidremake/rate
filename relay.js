// relay.js - WebSocket message relay for realtime applications.
//
// Two kinds of clients share one relay:
//   - endpoints   (connect with ?role=agent&id=<id>)
//       Long-lived connections that publish messages. Everything they send
//       is forwarded to every connected controller.
//   - controllers (connect with ?role=operator)
//       Receive every published message. They can address a message back to
//       one endpoint by sending { "to": "<id>", "payload": <object> }.
//
// Routes:
//   GET /          status page (index.html)
//   GET /status    JSON health: { ok, agents }
//
// Run:
//   npm install
//   npm start
//
// Env:
//   PORT   listening port (default 8080)
//   TOKEN  optional shared secret; clients must pass ?token=<value>
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = process.env.PORT || 8080;
const TOKEN = process.env.TOKEN || "";
const endpoints = new Map();
const controllers = new Set();

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://x");
  if (url.pathname === "/status") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ ok: true, agents: endpoints.size }));
  }
  if (url.pathname === "/" || url.pathname === "/index.html") {
    fs.readFile(path.join(__dirname, "index.html"), (err, data) => {
      if (err) { res.writeHead(404); return res.end("not found"); }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
    return;
  }
  res.writeHead(404);
  res.end("not found");
});

const wss = new WebSocketServer({ server });

const open = (ws) => ws && ws.readyState === WebSocket.OPEN;
const send = (ws, obj) => { if (open(ws)) ws.send(JSON.stringify(obj)); };

wss.on("connection", (ws, req) => {
  const q = new URL(req.url, "http://x").searchParams;
  if (TOKEN && q.get("token") !== TOKEN) return ws.close(1008, "bad token");
  const role = q.get("role");

  if (role === "agent") {
    // endpoint: publish to all controllers, one id per connection
    const id = q.get("id");
    if (!id) return ws.close(1008, "id required");
    endpoints.set(id, ws);
    controllers.forEach((ctrl) => send(ctrl, { type: "agent_online", id }));
    ws.on("message", (data) => {
      let msg; try { msg = JSON.parse(data); } catch { return; }
      controllers.forEach((ctrl) => send(ctrl, { type: "agent_msg", id, payload: msg }));
    });
    ws.on("close", () => {
      if (endpoints.get(id) !== ws) return; // replaced by a reconnect
      endpoints.delete(id);
      controllers.forEach((ctrl) => send(ctrl, { type: "agent_offline", id }));
    });
  } else if (role === "operator") {
    // controller: receives the stream, replies are addressed through the relay
    controllers.add(ws);
    send(ws, { type: "agents", ids: [...endpoints.keys()] });
    ws.on("message", (data) => {
      let msg; try { msg = JSON.parse(data); } catch { return; }
      send(endpoints.get(msg.to), msg.payload);
    });
    ws.on("close", () => controllers.delete(ws));
  } else {
    ws.close(1008, "role required");
  }
});

server.listen(PORT, () => console.log("relay + site on :" + PORT));
