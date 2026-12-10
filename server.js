const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const geoip = require('geoip-lite');

const ALLOW_ANY = process.env.ALLOW_ANY === '1';
const app = express();
app.set('trust proxy', true);
app.use(express.static(__dirname + '/public'));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

let waiting = null;
const reports = new Map();
const banned = new Set();

const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const sendAll = o => wss.clients.forEach(c => send(c, o));
const online = () => sendAll({ t: 'online', n: wss.clients.size });

function unpair(ws, notify = true) {
  if (waiting === ws) waiting = null;
  const p = ws.partner;
  ws.partner = null;
  if (p) { p.partner = null; if (notify) send(p, { t: 'left' }); }
}

function match(ws) {
  unpair(ws, true);
  if (waiting && waiting !== ws && waiting.readyState === 1) {
    const other = waiting; waiting = null;
    ws.partner = other; other.partner = ws;
    send(ws, { t: 'matched' }); send(other, { t: 'matched' });
  } else {
    waiting = ws; send(ws, { t: 'waiting' });
  }
}

wss.on('connection', (ws, req) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const country = (geoip.lookup(ip) || {}).country;
  if (banned.has(ip)) { send(ws, { t: 'blocked', why: 'banned' }); return ws.close(); }
  if (!ALLOW_ANY && country !== 'SY') { send(ws, { t: 'blocked', why: 'country' }); return ws.close(); }

  ws.ip = ip; ws.partner = null; ws.last = 0;
  online();

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'find') return match(ws);
    if (m.t === 'leave') return unpair(ws);
    if (m.t === 'msg' && ws.partner) {
      const now = Date.now();
      if (now - ws.last < 300) return;
      ws.last = now;
      const text = String(m.text || '').slice(0, 1000);
      if (text.trim()) send(ws.partner, { t: 'msg', text });
    }
    if (m.t === 'report' && ws.partner) {
      const p = ws.partner, n = (reports.get(p.ip) || 0) + 1;
      reports.set(p.ip, n);
      if (n >= 3) { banned.add(p.ip); send(p, { t: 'blocked', why: 'banned' }); p.close(); }
      unpair(ws); send(ws, { t: 'reported' });
    }
  });

  ws.on('close', () => { unpair(ws); online(); });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('http://localhost:' + PORT));

