// Mito messenger — single-port server: static files + WebSocket relay + history
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8807;
const ROOT = __dirname;
const HISTORY_FILE = path.join(ROOT, "history.json");

// ---------- history persistence ----------
let history = {}; // roomKey -> [{from, text, ts}]
try { history = JSON.parse(fs.readFileSync(HISTORY_FILE, "utf8")); } catch(e) { history = {}; }
function saveHistory() {
  try { fs.writeFileSync(HISTORY_FILE, JSON.stringify(history)); } catch(e) {}
}
setInterval(saveHistory, 10000);

// ---------- static server ----------
const MIME = {".html":"text/html",".js":"text/javascript",".css":"text/css",".png":"image/png",".ttf":"font/ttf",".json":"application/json",".svg":"image/svg+xml",".webmanifest":"application/manifest+json"};
function serve(req, res) {
  let p = req.url.split("?")[0];
  if (p === "/") p = "/index.html";
  const file = path.join(ROOT, p);
  if (!file.startsWith(ROOT)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end("not found"); }
    res.writeHead(200, {"Content-Type": MIME[path.extname(file)] || "application/octet-stream"});
    res.end(data);
  });
}

const server = http.createServer(serve);

// ---------- websocket relay ----------
const wss = new WebSocketServer({ server, path: "/mito-ws" });
// roomKey -> Set of sockets with meta {name, avatar}
const rooms = new Map();

function broadcast(roomKey, obj, except) {
  const set = rooms.get(roomKey);
  if (!set) return;
  const msg = JSON.stringify(obj);
  for (const ws of set) {
    if (ws !== except && ws.readyState === 1) ws.send(msg);
  }
}

wss.on("connection", (ws, req) => {
  ws.meta = { room: null, name: null };
  ws.on("message", (raw) => {
    let m; try { m = JSON.parse(raw); } catch(e) { return; }
    const t = m.type;

    if (t === "join") {
      const roomKey = (m.room || "lobby").toLowerCase();
      ws.meta.room = roomKey;
      ws.meta.name = (m.name || "کاربر").slice(0, 30);
      if (!rooms.has(roomKey)) rooms.set(roomKey, new Set());
      rooms.get(roomKey).add(ws);
      // send history (last 100)
      const hist = (history[roomKey] || []).slice(-100);
      ws.send(JSON.stringify({ type: "history", messages: hist }));
      // tell others
      broadcast(roomKey, { type: "system", text: ws.meta.name + " وارد شد", ts: Date.now() }, ws);
      // member list
      const members = [...rooms.get(roomKey)].map(s => ({ name: s.meta.name }));
      broadcast(roomKey, { type: "members", members });
    }

    if (t === "msg") {
      const roomKey = ws.meta.room;
      if (!roomKey) return;
      const entry = { from: ws.meta.name, text: String(m.text||"").slice(0, 2000), ts: m.ts || Date.now() };
      if (m.sticker) entry.sticker = String(m.sticker).slice(0, 8);
      if (m.replyTo && m.replyTo.from) entry.replyTo = { from: String(m.replyTo.from).slice(0,30), text: String(m.replyTo.text||"").slice(0,120) };
      if (!history[roomKey]) history[roomKey] = [];
      history[roomKey].push(entry);
      if (history[roomKey].length > 500) history[roomKey] = history[roomKey].slice(-500);
      broadcast(roomKey, { type: "msg", ...entry });
    }

    if (t === "typing") {
      broadcast(ws.meta.room, { type: "typing", name: ws.meta.name }, ws);
    }

    if (t === "leave") {
      const rk = ws.meta.room;
      if (rk && rooms.has(rk)) {
        rooms.get(rk).delete(ws);
        broadcast(rk, { type: "system", text: ws.meta.name + " خارج شد", ts: Date.now() });
        const members = [...rooms.get(rk)].map(s => ({ name: s.meta.name }));
        broadcast(rk, { type: "members", members });
      }
    }
  });

  ws.on("close", () => {
    const rk = ws.meta.room;
    if (rk && rooms.has(rk)) {
      rooms.get(rk).delete(ws);
      broadcast(rk, { type: "system", text: (ws.meta.name||"کاربر") + " خارج شد", ts: Date.now() });
      const members = [...rooms.get(rk)].map(s => ({ name: s.meta.name }));
      broadcast(rk, { type: "members", members });
    }
  });
});

server.listen(PORT, "0.0.0.0", () => console.log("Mito server on", PORT));
