// Circle Elimination Football - relay server (rooms + presence + state broadcast)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const page = path.join(__dirname, 'public', 'index.html');

const srv = http.createServer((q, s) => {
  if (q.url === '/healthz') { s.end('ok'); return; }
  s.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  s.end(fs.readFileSync(page));
});
const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: 8192 });
const rooms = new Map();
let nid = 0;

const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
function clean(p) {
  const o = {};
  if (typeof p.name === 'string') o.name = p.name.slice(0, 12);
  if (typeof p.flag === 'string' && /^[A-Z]{2}$/.test(p.flag)) o.flag = p.flag;
  if (typeof p.off === 'number' && isFinite(p.off)) o.off = Math.max(-1, Math.min(1, p.off));
  if (typeof p.ready === 'boolean') o.ready = p.ready;
  return o;
}
function mark(r) {
  if (r.dirty) return;
  r.dirty = true;
  setTimeout(() => {
    r.dirty = false;
    const out = JSON.stringify({ t: 'peers', list: [...r.set].map(o => ({ peer: o.id, presence: o.pres })) });
    for (const o of r.set) if (o.ws.readyState === 1) o.ws.send(out);
  }, 50);
}

wss.on('connection', ws => {
  const c = { id: 'p' + (++nid).toString(36) + Math.random().toString(36).slice(2, 6), ws, room: null, pres: {}, alive: true };
  ws.on('pong', () => { c.alive = true; });
  ws.on('message', buf => {
    let m; try { m = JSON.parse(buf); } catch { return; }
    if (m.t === 'join' && !c.room) {
      const code = String(m.room || '').toLowerCase().replace(/[^a-z0-9_.-]/g, '').slice(0, 40) || 'arena';
      let r = rooms.get(code);
      if (!r) { r = { code, set: new Set(), dirty: false }; rooms.set(code, r); }
      if (r.set.size >= 12) { send(ws, { t: 'full' }); ws.close(); return; }
      c.room = r; r.set.add(c);
      send(ws, { t: 'hello', id: c.id });
      mark(r);
    } else if (!c.room) {
      return;
    } else if (m.t === 'pres' && m.p && typeof m.p === 'object') {
      Object.assign(c.pres, clean(m.p)); mark(c.room);
    } else if (m.t === 'emit' && m.topic === 'st') {
      const out = JSON.stringify({ t: 'msg', topic: 'st', from: c.id, data: m.data });
      for (const o of c.room.set) if (o !== c && o.ws.readyState === 1) o.ws.send(out);
    }
  });
  ws.on('close', () => {
    if (!c.room) return;
    c.room.set.delete(c);
    if (!c.room.set.size) rooms.delete(c.room.code); else mark(c.room);
  });
});
setInterval(() => {
  wss.clients.forEach(ws => {
    const c = ws; if (c.dead) return ws.terminate();
    c.dead = true; ws.ping();
    ws.once('pong', () => { c.dead = false; });
  });
}, 30000);
srv.listen(PORT, () => console.log('Game running on port ' + PORT));
