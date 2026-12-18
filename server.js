// Relay server: serves the page and passes messages between a controller holder ("host") and a guide.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
const ALPHA = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const newCode = () => Array.from(crypto.randomBytes(8), b => ALPHA[b % ALPHA.length]).join('');
const rooms = new Map(), fails = new Map(), hosts = new Map();

const server = http.createServer((req, res) => {
  if (req.url !== '/' && req.url !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
    'Content-Security-Policy': "default-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; script-src 'self' 'unsafe-inline'; connect-src 'self' wss: ws:"
  });
  res.end(page);
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 2048 });
const out = (s, o) => { if (s && s.readyState === 1) s.send(JSON.stringify(o)); };
const ipOf = req => (req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress;

wss.on('connection', (ws, req) => {
  const ip = ipOf(req); let room = null, role = null;
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (!room && m.t === 'host') {
      if ((hosts.get(ip) || 0) >= 5) return out(ws, { t: 'error', reason: 'ratelimit' });
      let code; do { code = newCode(); } while (rooms.has(code));
      room = { code, ip, host: ws, guest: null, ok: false }; role = 'host';
      rooms.set(code, room); hosts.set(ip, (hosts.get(ip) || 0) + 1);
      return out(ws, { t: 'room', code });
    }
    if (!room && m.t === 'join') {
      const now = Date.now(), recent = (fails.get(ip) || []).filter(t => now - t < 60000);
      if (recent.length >= 8) return out(ws, { t: 'error', reason: 'ratelimit' });
      const r = rooms.get(String(m.code || '').toUpperCase());
      if (!r || r.guest) { recent.push(now); fails.set(ip, recent); return out(ws, { t: 'error', reason: r ? 'busy' : 'notfound' }); }
      r.guest = ws; room = r; role = 'guest';
      out(ws, { t: 'waiting' }); return out(r.host, { t: 'guest' });
    }
    if (!room) return;

    if (role === 'host') {
      if (m.t === 'approve' && room.guest) { room.ok = true; out(room.guest, { t: 'approved' }); }
      else if ((m.t === 'deny' || m.t === 'kick') && room.guest) { const g = room.guest; room.guest = null; room.ok = false; g.close(); }
      else if (m.t === 'msg' && room.ok) out(room.guest, { t: 'msg', d: m.d });
    } else if (m.t === 'msg' && room.ok) out(room.host, { t: 'msg', d: m.d });
  });

  ws.on('close', () => {
    if (!room) return;
    if (role === 'host') {
      rooms.delete(room.code); hosts.set(room.ip, Math.max(0, (hosts.get(room.ip) || 1) - 1));
      if (room.guest) room.guest.close();
    } else if (room.guest === ws) {
      room.guest = null; room.ok = false; out(room.host, { t: 'guest-left' });
    }
  });
});

setInterval(() => wss.clients.forEach(c => { if (!c.isAlive) return c.terminate(); c.isAlive = false; c.ping(); }), 30000);
setInterval(() => { const now = Date.now(); fails.forEach((v, k) => { const r = v.filter(t => now - t < 60000); r.length ? fails.set(k, r) : fails.delete(k); }); }, 60000);
server.listen(PORT, () => console.log('Tapper relay listening on ' + PORT));
