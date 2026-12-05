'use strict';
/**
 * BATTLE PRIVS — servidor online em tempo real
 * - Serve o index.html (HTTP) e aceita jogadores por WebSocket na MESMA porta.
 * - Matchmaking por sala (modo / competitivo / duelo / dupla / leve).
 * - Retransmite posição, tiros, danos, abates, bots do host, barricadas etc.
 *
 * Uso:  npm install && npm start     (PORT opcional, padrão 3000)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 3000;
const LOBBY_SECS = 15;          // contagem da sala (o cliente também usa 15)
const RESYNC_EVERY = 5;         // reenvia o tempo da sala a cada N segundos
const MAX_MSGS_PER_SEC = 240;   // limite por jogador (anti-flood)
const MAX_PAYLOAD = 64 * 1024;

/* ---------- HTTP: serve index.html ---------- */
const INDEX = path.join(__dirname, 'index.html');
let htmlRaw = null, htmlGz = null, htmlMtime = 0;
function loadHtml() {
  try {
    const st = fs.statSync(INDEX);
    if (st.mtimeMs !== htmlMtime) {
      htmlRaw = fs.readFileSync(INDEX);
      htmlGz = zlib.gzipSync(htmlRaw, { level: 9 });
      htmlMtime = st.mtimeMs;
    }
  } catch (e) { htmlRaw = null; htmlGz = null; }
}
loadHtml();

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, players: sockets.size, lobbies: lobbies.size, matches: matches.size }));
  }
  if (url === '/' || url === '/index.html') {
    loadHtml();
    if (!htmlRaw) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('index.html não encontrado ao lado do server.js'); }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff' };
    if (gz) h['Content-Encoding'] = 'gzip';
    res.writeHead(200, h);
    return res.end(gz ? htmlGz : htmlRaw);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

/* ---------- estado ---------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });
const sockets = new Set();
const lobbies = new Map();   // id -> lobby
const matches = new Map();   // id -> match
let nextPlayer = 1, nextRoom = 1;

const num = (v, lim = 1e5) => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) < lim;
const bit = v => (v ? 1 : 0);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(typeof o === 'string' ? o : JSON.stringify(o)); };

/* ---------- salas de espera ---------- */
function maxPlayers(p) {
  return p.du ? 2 : p.m === 6 ? 16 : p.m === 5 ? 20 : p.m === 0 ? 24 : p.l ? 12 : 30;
}
const lobbyKey = p => [p.m, p.c, p.du, p.dq, p.l].join('|');

function lobbyBroadcast(lb) {
  const msg = JSON.stringify({ t: 'lobby', left: lb.left, n: lb.players.size, seed: lb.seed });
  for (const p of lb.players.values()) send(p.ws, msg);
}

function joinLobby(p) {
  const key = lobbyKey(p);
  let lb = null;
  for (const l of lobbies.values()) if (l.key === key && l.players.size < l.max) { lb = l; break; }
  if (!lb) {
    lb = { id: nextRoom++, key, players: new Map(), left: LOBBY_SECS, max: maxPlayers(p), min: p.du ? 2 : 1, seed: (Math.random() * 1e9) | 0, c: p.c, du: p.du, dq: p.dq, tick: 0, timer: null };
    lb.timer = setInterval(() => lobbyTick(lb), 1000);
    lobbies.set(lb.id, lb);
  }
  lb.players.set(p.id, p);
  p.lobby = lb;
  lobbyBroadcast(lb);
  if (lb.players.size >= lb.max) startMatch(lb);
}

function lobbyTick(lb) {
  lb.left = Math.max(0, lb.left - 1);
  if (lb.left > 0) { if (++lb.tick % RESYNC_EVERY === 0) lobbyBroadcast(lb); return; }
  if (lb.players.size < lb.min) { lb.left = LOBBY_SECS; lobbyBroadcast(lb); return; }   // duelo espera o 2º jogador
  startMatch(lb);
}

function leaveLobby(p) {
  const lb = p.lobby; if (!lb) return;
  p.lobby = null;
  lb.players.delete(p.id);
  if (!lb.players.size) { clearInterval(lb.timer); lobbies.delete(lb.id); return; }
  lobbyBroadcast(lb);
}

/* ---------- partidas ---------- */
function startMatch(lb) {
  clearInterval(lb.timer); lobbies.delete(lb.id);
  const players = [...lb.players.values()];
  if (!players.length) return;
  const m = { id: nextRoom++, players: new Map(), host: players[0].id, du: lb.du };
  matches.set(m.id, m);
  for (const p of players) { p.lobby = null; p.match = m; m.players.set(p.id, p); }
  const msg = JSON.stringify({
    t: 'start', host: m.host, c: lb.c, du: lb.du, dq: lb.dq, seed: lb.seed,
    ps: players.map(p => ({ id: p.id, n: p.n, skin: p.skin, pro: p.pro, cc: p.cc }))
  });
  for (const p of players) send(p.ws, msg);
}

function leaveMatch(p) {
  const m = p.match; if (!m) return;
  p.match = null;
  m.players.delete(p.id);
  if (!m.players.size) { matches.delete(m.id); return; }
  const left = JSON.stringify({ t: 'left', id: p.id });
  for (const q of m.players.values()) send(q.ws, left);
  if (m.host === p.id) {
    m.host = m.players.keys().next().value;
    const h = JSON.stringify({ t: 'host', id: m.host });
    for (const q of m.players.values()) send(q.ws, h);
  }
}

function leaveAll(p) { leaveLobby(p); leaveMatch(p); }

function relay(p, obj) {           // para todos, menos quem enviou
  const m = p.match; if (!m) return;
  const s = JSON.stringify(obj);
  for (const q of m.players.values()) if (q !== p) send(q.ws, s);
}

/* ---------- mensagens do jogador ---------- */
function onMessage(p, m) {
  switch (m.t) {
    case 'join': {
      leaveAll(p);
      p.n = String(m.n || 'Jogador').slice(0, 12);
      p.skin = Math.max(0, Math.min(99, m.skin | 0));
      p.c = bit(m.c); p.l = bit(m.l); p.du = bit(m.du); p.dq = bit(m.dq); p.cc = bit(m.cc); p.pro = bit(m.pro);
      p.m = Math.max(0, Math.min(9, m.m | 0));
      joinLobby(p);
      return;
    }
    case 'leave': leaveAll(p); return;
  }
  if (!p.match) return;
  const mt = p.match;
  switch (m.t) {
    case 'p':
      if (!num(m.x) || !num(m.y) || !num(m.z) || !num(m.yaw, 100)) return;
      relay(p, { t: 'p', id: p.id, x: m.x, y: m.y, z: m.z, yaw: m.yaw, w: m.w | 0, n: bit(m.n), c: bit(m.c) });
      return;
    case 'b':                                   // bots: só o host manda
      if (mt.host !== p.id || !Array.isArray(m.a) || m.a.length > 160) return;
      relay(p, { t: 'b', a: m.a });
      return;
    case 'f':
      if (!Array.isArray(m.a) || !Array.isArray(m.b) || m.a.length !== 3 || m.b.length !== 3) return;
      if (!m.a.every(v => num(v)) || !m.b.every(v => num(v))) return;
      relay(p, { t: 'f', a: m.a, b: m.b, w: m.w == null ? null : m.w | 0 });
      return;
    case 'dmg': {                               // dano em outro jogador: vai só pro alvo
      const to = mt.players.get(m.to);
      if (!to || to === p || !num(m.d, 1000)) return;
      send(to.ws, { t: 'dmg', from: p.id, d: Math.max(0, Math.min(500, m.d)), bot: bit(m.bot) });
      return;
    }
    case 'hit': {                               // dano em bot: vai pro host (que simula os bots)
      const h = mt.players.get(mt.host);
      if (!h || h === p || !num(m.i, 1000) || !num(m.d, 1000)) return;
      send(h.ws, { t: 'hit', from: p.id, i: m.i, d: Math.max(0, Math.min(500, m.d)) });
      return;
    }
    case 'd': relay(p, { t: 'd', id: p.id, by: m.by == null ? 0 : m.by }); return;
    case 'pk': if (num(m.i, 1e5)) relay(p, { t: 'pk', i: m.i }); return;
    case 'sc': if (num(m.i, 1e5)) relay(p, { t: 'sc', i: m.i }); return;
    case 'em': relay(p, { t: 'em', id: p.id, k: m.k | 0 }); return;
    case 'rv':
      if (!Array.isArray(m.p) || m.p.length !== 3 || !m.p.every(v => num(v))) return;
      relay(p, { t: 'rv', id: p.id, a: bit(m.a), i: m.i, p: m.p });
      return;
    case 'trs':
      if (!Array.isArray(m.p) || m.p.length !== 3 || !m.p.every(v => num(v))) return;
      relay(p, { t: 'trs', id: p.id, p: m.p });
      return;
    case 'bcp':
      if (!num(m.x) || !num(m.z) || !num(m.a, 100) || !num(m.y, 1e4)) return;
      relay(p, { t: 'bcp', id: m.id, x: m.x, z: m.z, a: m.a, y: m.y, o: m.o });
      return;
    case 'bcd': relay(p, { t: 'bcd', id: m.id, d: num(m.d, 1e4) ? m.d : 0 }); return;
    case 'bcx': relay(p, { t: 'bcx', id: m.id }); return;
  }
}

/* ---------- conexões ---------- */
wss.on('connection', ws => {
  const p = { id: nextPlayer++, ws, n: 'Jogador', skin: 0, lobby: null, match: null, bucket: MAX_MSGS_PER_SEC, ts: Date.now() };
  sockets.add(ws);
  send(ws, { t: 'hi', id: p.id });

  ws.on('message', data => {
    const now = Date.now();
    p.bucket = Math.min(MAX_MSGS_PER_SEC, p.bucket + (now - p.ts) * MAX_MSGS_PER_SEC / 1000);
    p.ts = now;
    if (--p.bucket < 0) return;                 // flood: descarta
    let m; try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    try { onMessage(p, m); } catch (e) { console.error('msg', e); }
  });
  ws.on('close', () => { sockets.delete(ws); leaveAll(p); });
  ws.on('error', () => {});
});

// derruba conexões mortas (ping/pong a cada 30s)
wss.on('connection', ws => { ws._dead = false; ws.on('pong', () => { ws._dead = false; }); });
setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws._dead) return ws.terminate();
    ws._dead = true; try { ws.ping(); } catch (e) {}
  });
}, 30000);

server.listen(PORT, () => console.log('Battle Privs online em http://localhost:' + PORT));

const bye = () => { try { wss.clients.forEach(w => w.close(1001)); } catch (e) {} server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 3000); };
process.on('SIGINT', bye); process.on('SIGTERM', bye);
