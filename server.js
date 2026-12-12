// Multiplayer lobby server: npm install && npm start
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 8080;
const MAX_PER_LOBBY = 20;
const http = require('http');
const fs = require('fs');
const path = require('path');
// HTTP: serve the game page (index.html) and a health check; WebSocket shares the same port
const httpServer = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(404); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 16384 });
const lobbies = new Map(); // lobbyId -> Set<ws>

const num = v => (Number.isFinite(+v) ? +v : 0);
const clip = s => String(s || '?').slice(0, 12);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function others(ws) {
  return [...(lobbies.get(ws.p.lobby) || [])].filter(w => w !== ws);
}
function leave(ws) {
  if (!ws.p) return;
  const L = lobbies.get(ws.p.lobby);
  if (L) {
    L.delete(ws);
    for (const w of L) send(w, { t: 'bye', id: ws.p.id });
    if (!L.size) lobbies.delete(ws.p.lobby);
  }
  ws.p = null;
}
const pub = p => ({ id: p.id, n: p.n, c: p.c, x: p.x, z: p.z, ry: p.ry, g: p.g, a: p.a, y: p.y, e: p.e });
let nextId = 1;

wss.on('connection', ws => {
  ws.alive = true; ws.last = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join') {
      const lobby = String(m.lobby || '').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 24);
      if (!lobby) return;
      leave(ws);
      let L = lobbies.get(lobby);
      if (!L) { L = new Set(); lobbies.set(lobby, L); }
      if (L.size >= MAX_PER_LOBBY) return send(ws, { t: 'full' });
      ws.p = { id: String(nextId++), lobby, n: clip(m.n), c: num(m.c), x: 0, z: 0, ry: 0, g: false, a: 0, y: 0, e: 0 };
      send(ws, { t: 'me', id: ws.p.id });
      send(ws, { t: 'list', peers: [...L].map(w => pub(w.p)) });
      L.add(ws);
      for (const w of others(ws)) send(w, { t: 's', ...pub(ws.p) });
    } else if (m.t === 'p' && ws.p) {
      const now = Date.now();
      if (now - ws.last < 40) return; // limit ~25 msg/s
      ws.last = now;
      Object.assign(ws.p, { x: num(m.x), z: num(m.z), ry: num(m.ry), n: clip(m.n), c: num(m.c), g: !!m.g, a: num(m.a) | 0, y: Math.max(0, Math.min(5, num(m.y))), e: Math.max(0, Math.min(9, num(m.e) | 0)) });
      for (const w of others(ws)) send(w, { t: 's', ...pub(ws.p) });
    } else if (m.t === 'chat' && ws.p) {
      const now = Date.now();
      if (now - (ws.lastChat || 0) < 400) return;
      ws.lastChat = now;
      const text = String(m.text || '').replace(/[\x00-\x1f]/g, '').trim().slice(0, 120);
      if (!text) return;
      const msg = { t: 'chat', id: ws.p.id, n: ws.p.n, c: ws.p.c, text };
      for (const w of lobbies.get(ws.p.lobby) || []) send(w, msg);
    } else if (m.t === 'stk' && ws.p) {
      const now = Date.now();
      if (now - (ws.lastStk || 0) < 800) return;
      ws.lastStk = now;
      const sticker = String(m.s || '').slice(0, 8);
      if (!sticker) return;
      const msg = { t: 'stk', id: ws.p.id, n: ws.p.n, c: ws.p.c, s: sticker };
      for (const w of lobbies.get(ws.p.lobby) || []) send(w, msg);
    } else if (m.t === 'sig' && ws.p) {
      const to = String(m.to || '');
      for (const w of others(ws)) if (w.p && w.p.id === to) send(w, { t: 'sig', from: ws.p.id, data: m.data });
    }
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; ws.ping();
  }
}, 30000);
httpServer.listen(PORT, () => console.log('Server listening on port ' + PORT));
