// Сервер комнат: раздаёт игру (index.html) и пересылает состояние игроков внутри комнаты.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_ROOM = 24;        // максимум подключений в одной комнате
const MAX_MSG = 8192;       // максимальный размер сообщения, байт
const MAX_PRESENCE = 6000;  // максимальный размер состояния одного игрока, символов
const page = fs.readFileSync(path.join(__dirname, 'index.html'));

const srv = http.createServer((q, r) => {
  if (q.url === '/healthz') return r.end('ok');
  r.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  r.end(page);
});

const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: MAX_MSG });
const rooms = new Map();
let nid = 0;

wss.on('connection', (ws) => {
  const c = { ws, id: 'p' + (++nid).toString(36) + Math.random().toString(36).slice(2, 5), pr: {}, room: null, tok: 40 };
  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (d) => {
    let m; try { m = JSON.parse(d); } catch { return; }
    if (m.t === 'join' && !c.room) {
      const name = String(m.room || '').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 24);
      if (!name) return ws.close();
      let r = rooms.get(name);
      if (!r) { r = { cl: new Map(), dirty: new Set(), gone: [] }; rooms.set(name, r); }
      if (r.cl.size >= MAX_ROOM) return ws.close(1013);
      c.room = r; r.cl.set(c.id, c);
      ws.send(JSON.stringify({ t: 'hi', id: c.id }));
      ws.send(JSON.stringify({ t: 'd', u: [...r.cl].map(([i, x]) => [i, x.pr]), g: [] }));
      r.dirty.add(c.id);
    } else if (m.t === 'p' && c.room && m.p && typeof m.p === 'object' && !Array.isArray(m.p)) {
      if (c.tok < 1) return;           // защита от слишком частых сообщений
      c.tok--;
      for (const k of Object.keys(m.p)) { if (m.p[k] === null) delete c.pr[k]; else c.pr[k] = m.p[k]; }
      if (JSON.stringify(c.pr).length > MAX_PRESENCE) c.pr = { n: c.pr.n };
      c.room.dirty.add(c.id);
    }
  });

  ws.on('close', () => {
    if (!c.room) return;
    c.room.cl.delete(c.id); c.room.dirty.delete(c.id); c.room.gone.push(c.id);
  });
  ws.on('error', () => {});
});

// Раз в 100 мс рассылаем в каждую комнату только то, что изменилось.
setInterval(() => {
  for (const [name, r] of rooms) {
    for (const c of r.cl.values()) c.tok = Math.min(60, c.tok + 4);
    if (r.dirty.size || r.gone.length) {
      const msg = JSON.stringify({
        t: 'd',
        u: [...r.dirty].filter((i) => r.cl.has(i)).map((i) => [i, r.cl.get(i).pr]),
        g: r.gone,
      });
      for (const c of r.cl.values()) if (c.ws.readyState === 1 && c.ws.bufferedAmount < 1e6) c.ws.send(msg);
      r.dirty.clear(); r.gone = [];
    }
    if (!r.cl.size) rooms.delete(name);
  }
}, 100);

// Отключаем «мёртвые» соединения.
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; ws.ping(); }
}, 30000);

srv.listen(PORT, () => console.log('Игра запущена: http://localhost:' + PORT));
