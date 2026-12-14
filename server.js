// Forest Walk 3D server: npm install && npm start
const { WebSocketServer } = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 8080;
const MAX_PER_LOBBY = 20;
const DAY = +process.env.DAY_SEC || 1200;     // 20 minutes of day
const NIGHT = +process.env.NIGHT_SEC || 300;  // 5 minutes of night
const CYCLE = DAY + NIGHT;
const TREES = 380, TREE_HP = 5, MAX_STRUCTS = 300;
const KINDS = new Set(['cabin', 'wall', 'floor', 'fire']);

const lobbies = new Map(); // id -> { clients:Set, epoch, felled:Set, hp:Map, structs:[], sid, emptySince }

const num = v => (Number.isFinite(+v) ? +v : 0);
const clip = s => String(s || '?').slice(0, 12);
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function getLobby(id) {
  let L = lobbies.get(id);
  if (!L) {
    L = { clients: new Set(), epoch: Date.now() - 100 * 1000, felled: new Set(), hp: new Map(), structs: [], sid: 0, emptySince: 0 };
    lobbies.set(id, L);
  }
  L.emptySince = 0;
  return L;
}
const phase = L => ((Date.now() - L.epoch) / 1000) % CYCLE;
function bcast(L, msg, except) {
  const s = JSON.stringify(msg);
  for (const w of L.clients) if (w !== except && w.readyState === 1) w.send(s);
}
const pub = p => ({ id: p.id, n: p.n, c: p.c, x: p.x, z: p.z, ry: p.ry, g: p.g, a: p.a, y: p.y, e: p.e, w: p.w, sw: p.sw });

// Sleep voting: when more than half of the players in the forest sleep at night, skip to morning.
function checkSleep(L) {
  const inForest = [...L.clients].filter(w => w.p && w.p.g);
  const sleepers = inForest.filter(w => w.p.sl);
  const night = phase(L) >= DAY;
  if (sleepers.length && night && sleepers.length * 2 > inForest.length) {
    L.epoch = Date.now(); // back to morning
    for (const w of L.clients) if (w.p) w.p.sl = false;
    bcast(L, { t: 'time', w: 0 });
    bcast(L, { t: 'wake' });
    bcast(L, { t: 'sleepinfo', n: 0, of: inForest.length });
    return;
  }
  if (sleepers.length && !night) { // morning came by itself
    for (const w of L.clients) if (w.p) w.p.sl = false;
    bcast(L, { t: 'wake' });
    bcast(L, { t: 'sleepinfo', n: 0, of: inForest.length });
    return;
  }
  bcast(L, { t: 'sleepinfo', n: sleepers.length, of: inForest.length });
}

function leave(ws) {
  if (!ws.p) return;
  const L = lobbies.get(ws.p.lobby);
  const id = ws.p.id;
  ws.p = null;
  if (L) {
    L.clients.delete(ws);
    bcast(L, { t: 'bye', id });
    if (!L.clients.size) L.emptySince = Date.now();
    else checkSleep(L);
  }
}

let nextId = 1;
const httpServer = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(404); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});
const wss = new WebSocketServer({ server: httpServer, maxPayload: 16384 });

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const now = Date.now();

    if (m.t === 'join') {
      const lobby = String(m.lobby || '').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 24);
      if (!lobby) return;
      leave(ws);
      const L = getLobby(lobby);
      if (L.clients.size >= MAX_PER_LOBBY) return send(ws, { t: 'full' });
      ws.p = { id: String(nextId++), lobby, n: clip(m.n), c: num(m.c), x: 0, z: 0, ry: 0, g: false, a: 0, y: 0, e: 0, w: 0, sw: 0, sl: false };
      send(ws, { t: 'me', id: ws.p.id, w: phase(L), day: DAY, night: NIGHT, felled: [...L.felled], structs: L.structs });
      send(ws, { t: 'list', peers: [...L.clients].map(w => pub(w.p)) });
      L.clients.add(ws);
      bcast(L, { t: 's', ...pub(ws.p) }, ws);
      return;
    }
    if (!ws.p) return;
    const L = lobbies.get(ws.p.lobby);
    if (!L) return;

    if (m.t === 'p') {
      if (now - (ws.last || 0) < 40) return; // ~25 msg/s
      ws.last = now;
      const wasForest = ws.p.g;
      Object.assign(ws.p, {
        x: num(m.x), z: num(m.z), ry: num(m.ry), n: clip(m.n), c: num(m.c), g: !!m.g, a: num(m.a) | 0,
        y: clamp(num(m.y), 0, 5), e: clamp(num(m.e) | 0, 0, 9), w: clamp(num(m.w) | 0, 0, 8), sw: num(m.sw) | 0,
      });
      if (!ws.p.g) ws.p.sl = false;
      bcast(L, { t: 's', ...pub(ws.p) }, ws);
      if (wasForest !== ws.p.g) checkSleep(L);
    } else if (m.t === 'chat') {
      if (now - (ws.lastChat || 0) < 400) return;
      ws.lastChat = now;
      const text = String(m.text || '').replace(/[\x00-\x1f]/g, '').trim().slice(0, 120);
      if (text) bcast(L, { t: 'chat', id: ws.p.id, n: ws.p.n, c: ws.p.c, text });
    } else if (m.t === 'stk') {
      if (now - (ws.lastStk || 0) < 800) return;
      ws.lastStk = now;
      const s = String(m.s || '').slice(0, 8);
      if (s) bcast(L, { t: 'stk', id: ws.p.id, n: ws.p.n, c: ws.p.c, s });
    } else if (m.t === 'sig') {
      const to = String(m.to || '');
      for (const w of L.clients) if (w !== ws && w.p && w.p.id === to) send(w, { t: 'sig', from: ws.p.id, data: m.data });
    } else if (m.t === 'chop') {
      if (now - (ws.lastChop || 0) < 150) return;
      ws.lastChop = now;
      const i = m.i | 0;
      if (i < 0 || i >= TREES || L.felled.has(i)) return;
      const hp = (L.hp.has(i) ? L.hp.get(i) : TREE_HP) - 1;
      if (hp <= 0) { L.felled.add(i); L.hp.delete(i); bcast(L, { t: 'tree', i, dead: true, by: ws.p.id }); }
      else { L.hp.set(i, hp); bcast(L, { t: 'tree', i, hp, by: ws.p.id }); }
    } else if (m.t === 'build') {
      if (!KINDS.has(m.k) || L.structs.length >= MAX_STRUCTS) return;
      if (now - (ws.lastBuild || 0) < 200) return;
      ws.lastBuild = now;
      const s = { id: ++L.sid, k: m.k, x: clamp(Math.round(num(m.x) * 100) / 100, -148, 148), z: clamp(Math.round(num(m.z) * 100) / 100, -148, 148), r: (m.r | 0) & 3, by: ws.p.id };
      L.structs.push(s);
      bcast(L, { t: 'build', s });
    } else if (m.t === 'sleep') {
      ws.p.sl = !!m.on && phase(L) >= DAY;
      checkSleep(L);
    }
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; ws.ping();
  }
  for (const [id, L] of lobbies) {
    if (L.clients.size) { bcast(L, { t: 'time', w: phase(L) }); checkSleep(L); }
    else if (L.emptySince && Date.now() - L.emptySince > 30 * 60 * 1000) lobbies.delete(id);
  }
}, 5000);

httpServer.listen(PORT, () => console.log('Server listening on port ' + PORT));
