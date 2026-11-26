'use strict';
const express = require('express'), http = require('http'), path = require('path'), fs = require('fs'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const nodemailer = require('nodemailer');

const PORT = process.env.PORT || 3000;
const DB_FILE = path.join(process.env.DATA_DIR || __dirname, 'data.json');
const h = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const rid = (n = 6) => crypto.randomBytes(n).toString('hex');
const safeEq = (a, b) => { const x = Buffer.from(a), y = Buffer.from(b); return x.length === y.length && crypto.timingSafeEqual(x, y); };

/* ---------- Speicherung (JSON-Datei) ---------- */
let DB = { users: {}, sessions: {}, codes: {}, friends: [], servers: {}, msgs: {} };
try { DB = Object.assign(DB, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch {}
let dirty = false;
const save = () => { dirty = true; };
const flush = () => { if (!dirty) return; dirty = false; fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(DB)); fs.renameSync(DB_FILE + '.tmp', DB_FILE); };
setInterval(flush, 1000);
setInterval(() => {
  const n = Date.now();
  for (const k in DB.codes) if (DB.codes[k].exp < n) delete DB.codes[k];
  for (const k in DB.sessions) if (DB.sessions[k].exp < n) delete DB.sessions[k];
  save();
}, 3600e3);
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { dirty = true; flush(); process.exit(0); });

/* ---------- E-Mail ---------- */
const mailer = process.env.SMTP_HOST ? nodemailer.createTransport({
  host: process.env.SMTP_HOST, port: +(process.env.SMTP_PORT || 587), secure: process.env.SMTP_SECURE === 'true',
  auth: { user: process.env.SMTP_USER, pass: process.env.SMTP_PASS }
}) : null;
async function sendCode(email, code) {
  if (!mailer) { console.log(`[DEV] Anmeldecode für ${email}: ${code}`); return; }
  await mailer.sendMail({
    from: process.env.MAIL_FROM || process.env.SMTP_USER, to: email, subject: 'Dein ORBIT-Anmeldecode',
    text: `Dein ORBIT-Code lautet: ${code}\n\nEr ist 10 Minuten gültig. Wenn du ihn nicht angefordert hast, ignoriere diese E-Mail.`
  });
}

/* ---------- Hilfsfunktionen ---------- */
const hits = new Map();
function limit(k, max, ms) {
  const n = Date.now(), a = (hits.get(k) || []).filter(t => n - t < ms);
  if (a.length >= max) return false;
  a.push(n); hits.set(k, a); return true;
}
setInterval(() => hits.clear(), 3600e3);
const clean = (s, n) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);
const slug = s => String(s || '').toLowerCase().trim().replace(/\s+/g, '-').replace(/[^a-z0-9äöüß-]/g, '').slice(0, 24);
const ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const rnd = n => Array.from({ length: n }, () => ALPHA[crypto.randomInt(ALPHA.length)]).join('');
const userByEmail = e => Object.values(DB.users).find(u => u.email === e);
function newUser(email, name) {
  let fid; do { fid = `ORBIT-${rnd(4)}-${rnd(4)}`; } while (Object.values(DB.users).some(u => u.friendId === fid));
  const u = { id: rid(6), email, name, friendId: fid, status: 'online', created: Date.now() };
  DB.users[u.id] = u; return u;
}
const rel = (a, b) => DB.friends.find(f => (f.a === a && f.b === b) || (f.a === b && f.b === a));
const friendsOf = uid => DB.friends.filter(f => f.st === 'ok' && (f.a === uid || f.b === uid)).map(f => f.a === uid ? f.b : f.a);
const myServers = uid => Object.values(DB.servers).filter(s => s.members.includes(uid));
const findCh = id => { for (const s of Object.values(DB.servers)) { const c = s.channels.find(c => c.id === id); if (c) return { s, c }; } return null; };
const related = uid => { const r = new Set(friendsOf(uid)); myServers(uid).forEach(s => s.members.forEach(m => r.add(m))); r.delete(uid); return r; };

/* ---------- WebSocket-Verwaltung ---------- */
const clients = new Map();       // uid -> Set<ws>
const voice = new Map();         // channelId -> Map<uid, ws>
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const toUser = (uid, o) => (clients.get(uid) || []).forEach(w => send(w, o));
const isOn = uid => clients.has(uid);
const pub = u => ({ id: u.id, name: u.name, status: isOn(u.id) && u.status !== 'offline' ? u.status : 'offline' });
const voiceFor = uid => {
  const out = {};
  myServers(uid).forEach(s => s.channels.filter(c => c.type === 'voice').forEach(c => { out[c.id] = [...(voice.get(c.id) || new Map()).keys()]; }));
  return out;
};
const broadcastVoice = s => s.members.forEach(i => toUser(i, { t: 'voice', state: voiceFor(i) }));
const broadcastUser = uid => related(uid).forEach(r => toUser(r, { t: 'user', user: pub(DB.users[uid]) }));

function access(uid, key) {
  if (typeof key !== 'string') return null;
  if (key.startsWith('c:')) { const f = findCh(key.slice(2)); return f && f.c.type === 'text' && f.s.members.includes(uid) ? { to: f.s.members } : null; }
  if (key.startsWith('d:')) {
    const [a, b] = key.slice(2).split('-');
    if (!DB.users[a] || !DB.users[b]) return null;
    return (a === uid || b === uid) && friendsOf(uid).includes(a === uid ? b : a) ? { to: [a, b] } : null;
  }
  return null;
}
function vleave(ws, uid) {
  const ch = ws.vch; if (!ch) return;
  const room = voice.get(ch);
  if (room && room.get(uid) === ws) { room.delete(uid); if (!room.size) voice.delete(ch); }
  ws.vch = null;
  const f = findCh(ch); if (f) broadcastVoice(f.s);
}
function handle(ws, uid, m) {
  if (m.t === 'msg') {
    const text = String(m.text || '').trim().slice(0, 2000), a = access(uid, m.key);
    if (!text || !a) return;
    const msg = { id: rid(6), u: uid, t: text, ts: Date.now() };
    const L = DB.msgs[m.key] = DB.msgs[m.key] || []; L.push(msg); if (L.length > 500) L.splice(0, L.length - 500);
    save(); a.to.forEach(i => toUser(i, { t: 'msg', key: m.key, m: msg }));
  } else if (m.t === 'vjoin') {
    const f = findCh(m.ch);
    if (!f || f.c.type !== 'voice' || !f.s.members.includes(uid)) return;
    vleave(ws, uid);
    const room = voice.get(f.c.id) || new Map();
    if (room.size >= 8 && !room.has(uid)) return send(ws, { t: 'error', error: 'Der Sprachkanal ist voll (max. 8).' });
    const peers = [...room.keys()].filter(i => i !== uid);
    room.set(uid, ws); voice.set(f.c.id, room); ws.vch = f.c.id;
    send(ws, { t: 'vpeers', ch: f.c.id, peers }); broadcastVoice(f.s);
  } else if (m.t === 'vleave') vleave(ws, uid);
  else if (m.t === 'rtc') {
    const room = voice.get(ws.vch), target = room && room.get(m.to);
    if (target && JSON.stringify(m.data || {}).length < 20000) send(target, { t: 'rtc', from: uid, data: m.data });
  }
}

/* ---------- HTTP ---------- */
const app = express();
if (process.env.TRUST_PROXY) app.set('trust proxy', 1);
app.use((req, res, next) => {
  res.set({
    'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer', 'X-Frame-Options': 'DENY',
    'Content-Security-Policy': "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; media-src 'self' blob:; img-src 'self' data:"
  });
  next();
});
app.use(express.json({ limit: '10kb' }));
app.use(express.static(path.join(__dirname, 'public')));

function auth(req, res, next) {
  const t = (req.headers.authorization || '').slice(7), s = t && DB.sessions[h(t)];
  if (!s || s.exp < Date.now() || !DB.users[s.uid]) return res.status(401).json({ error: 'Nicht angemeldet.' });
  req.u = DB.users[s.uid]; req.th = h(t); next();
}

app.get('/api/config', (req, res) => {
  let ice = [{ urls: 'stun:stun.l.google.com:19302' }];
  try { if (process.env.ICE_SERVERS) ice = JSON.parse(process.env.ICE_SERVERS); } catch {}
  res.json({ iceServers: ice });
});

app.post('/api/auth/request', async (req, res) => {
  const email = String(req.body.email || '').trim().toLowerCase();
  if (email.length > 254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return res.status(400).json({ error: 'Bitte gib eine gültige E-Mail-Adresse ein.' });
  if (!limit('r:' + email, 3, 10 * 60e3) || !limit('ri:' + req.ip, 15, 10 * 60e3)) return res.status(429).json({ error: 'Zu viele Versuche. Bitte warte ein paar Minuten.' });
  const code = String(crypto.randomInt(0, 1e6)).padStart(6, '0');
  DB.codes[email] = { hash: h(code), exp: Date.now() + 600e3, tries: 0 }; save();
  try { await sendCode(email, code); } catch (e) { console.error('Mailfehler:', e.message); return res.status(500).json({ error: 'Die E-Mail konnte nicht gesendet werden.' }); }
  res.json({ ok: true });
});

app.post('/api/auth/verify', (req, res) => {
  const email = String(req.body.email || '').trim().toLowerCase(), code = String(req.body.code || '').trim();
  if (!limit('v:' + req.ip, 30, 10 * 60e3)) return res.status(429).json({ error: 'Zu viele Versuche.' });
  const c = DB.codes[email];
  if (!c || c.exp < Date.now()) return res.status(400).json({ error: 'Der Code ist abgelaufen. Fordere einen neuen an.' });
  if (c.tries >= 5) { delete DB.codes[email]; save(); return res.status(429).json({ error: 'Zu viele falsche Eingaben. Fordere einen neuen Code an.' }); }
  c.tries++;
  if (!safeEq(h(code), c.hash)) { save(); return res.status(400).json({ error: 'Falscher Code.' }); }
  let u = userByEmail(email);
  if (!u) {
    const name = clean(req.body.name, 24);
    if (!name) { c.tries--; return res.status(400).json({ needName: true, error: 'Wähle einen Profilnamen.' }); }
    u = newUser(email, name);
  }
  delete DB.codes[email];
  const token = rid(24); DB.sessions[h(token)] = { uid: u.id, exp: Date.now() + 30 * 864e5 }; save();
  res.json({ token });
});

app.post('/api/auth/logout', auth, (req, res) => { delete DB.sessions[req.th]; save(); res.json({ ok: true }); });

app.get('/api/bootstrap', auth, (req, res) => {
  const me = req.u, P = i => pub(DB.users[i]);
  res.json({
    me: { id: me.id, name: me.name, status: me.status, email: me.email, friendId: me.friendId },
    friends: friendsOf(me.id).map(P),
    incoming: DB.friends.filter(f => f.st === 'pending' && f.b === me.id).map(f => P(f.a)),
    outgoing: DB.friends.filter(f => f.st === 'pending' && f.a === me.id).map(f => P(f.b)),
    servers: myServers(me.id).map(s => ({ id: s.id, name: s.name, owner: s.owner, invite: s.invite, channels: s.channels, members: s.members.map(P) })),
    voice: voiceFor(me.id)
  });
});

app.patch('/api/me', auth, (req, res) => {
  const u = req.u;
  if (req.body.name !== undefined) { const n = clean(req.body.name, 24); if (n) u.name = n; }
  if (['online', 'idle', 'dnd', 'offline'].includes(req.body.status)) u.status = req.body.status;
  save(); broadcastUser(u.id); res.json({ ok: true });
});

/* Freunde */
app.post('/api/friends/add', auth, (req, res) => {
  const me = req.u; let t;
  if (!limit('fa:' + me.id, 20, 3600e3)) return res.status(429).json({ error: 'Zu viele Anfragen. Versuche es später erneut.' });
  if (req.body.userId) { t = DB.users[String(req.body.userId)]; if (t && !related(me.id).has(t.id)) t = null; }
  else { const fid = String(req.body.friendId || '').trim().toUpperCase(); t = Object.values(DB.users).find(u => u.friendId === fid); }
  if (!t || t.id === me.id) return res.status(404).json({ error: 'Keine Person mit dieser ID gefunden.' });
  const r = rel(me.id, t.id);
  if (r) {
    if (r.st === 'ok') return res.status(400).json({ error: 'Ihr seid bereits befreundet.' });
    if (r.b !== me.id) return res.status(400).json({ error: 'Die Anfrage wurde bereits gesendet.' });
    r.st = 'ok';
  } else DB.friends.push({ a: me.id, b: t.id, st: 'pending' });
  save(); toUser(t.id, { t: 'refresh' }); toUser(me.id, { t: 'refresh' });
  res.json({ ok: true, name: t.name });
});
app.post('/api/friends/respond', auth, (req, res) => {
  const r = rel(req.u.id, String(req.body.id));
  if (!r || r.st !== 'pending' || r.b !== req.u.id) return res.status(404).json({ error: 'Anfrage nicht gefunden.' });
  if (req.body.accept) r.st = 'ok'; else DB.friends.splice(DB.friends.indexOf(r), 1);
  save(); toUser(r.a, { t: 'refresh' }); res.json({ ok: true });
});
app.delete('/api/friends/:id', auth, (req, res) => {
  const r = rel(req.u.id, req.params.id);
  if (r) { DB.friends.splice(DB.friends.indexOf(r), 1); save(); toUser(r.a, { t: 'refresh' }); toUser(r.b, { t: 'refresh' }); }
  res.json({ ok: true });
});

/* Server und Kanäle */
const notifyServer = s => s.members.forEach(i => toUser(i, { t: 'refresh' }));
app.post('/api/servers', auth, (req, res) => {
  const name = clean(req.body.name, 32);
  if (!name) return res.status(400).json({ error: 'Bitte gib einen Servernamen ein.' });
  if (myServers(req.u.id).length >= 20) return res.status(400).json({ error: 'Du kannst höchstens 20 Servern angehören.' });
  const s = {
    id: rid(6), name, owner: req.u.id, invite: rnd(8), members: [req.u.id],
    channels: [{ id: rid(6), name: 'allgemein', type: 'text' }, { id: rid(6), name: 'Lounge', type: 'voice' }]
  };
  DB.servers[s.id] = s; save(); res.json({ id: s.id });
});
app.post('/api/servers/join', auth, (req, res) => {
  if (!limit('sj:' + req.u.id, 10, 600e3)) return res.status(429).json({ error: 'Zu viele Versuche.' });
  const code = String(req.body.invite || '').trim().toUpperCase(), s = Object.values(DB.servers).find(x => x.invite === code);
  if (!s) return res.status(404).json({ error: 'Einladungscode nicht gefunden.' });
  if (s.members.includes(req.u.id)) return res.status(400).json({ error: 'Du bist bereits Mitglied.' });
  if (s.members.length >= 200) return res.status(400).json({ error: 'Der Server ist voll.' });
  s.members.push(req.u.id); save(); notifyServer(s); res.json({ id: s.id });
});
app.post('/api/servers/:id/channels', auth, (req, res) => {
  const s = DB.servers[req.params.id];
  if (!s || s.owner !== req.u.id) return res.status(403).json({ error: 'Nur der Server-Besitzer kann Kanäle erstellen.' });
  const type = req.body.type === 'voice' ? 'voice' : 'text';
  const name = type === 'text' ? slug(req.body.name) : clean(req.body.name, 24);
  if (!name) return res.status(400).json({ error: 'Bitte gib einen gültigen Kanalnamen ein.' });
  if (s.channels.length >= 30) return res.status(400).json({ error: 'Maximal 30 Kanäle pro Server.' });
  const c = { id: rid(6), name, type }; s.channels.push(c); save(); notifyServer(s); res.json({ id: c.id });
});

/* Nachrichten und Suche */
app.get('/api/messages', auth, (req, res) => {
  if (!access(req.u.id, req.query.key)) return res.status(403).json({ error: 'Kein Zugriff.' });
  res.json({ msgs: (DB.msgs[req.query.key] || []).slice(-100) });
});
app.get('/api/search', auth, (req, res) => {
  const q = String(req.query.q || '').trim().toLowerCase().slice(0, 50), out = [], uid = req.u.id;
  if (!q) return res.json({ results: [] });
  myServers(uid).forEach(s => s.channels.filter(c => c.type === 'text' && c.name.includes(q)).forEach(c => out.push({ type: 'ch', s: s.id, c: c.id, label: '#' + c.name + ' · ' + s.name })));
  const keys = [...myServers(uid).flatMap(s => s.channels.filter(c => c.type === 'text').map(c => 'c:' + c.id)), ...friendsOf(uid).map(f => 'd:' + [uid, f].sort().join('-'))];
  for (const k of keys) {
    for (const m of (DB.msgs[k] || [])) {
      if (!m.t.toLowerCase().includes(q)) continue;
      let label;
      if (k[0] === 'c') { const f = findCh(k.slice(2)); label = '#' + f.c.name + ' · ' + f.s.name; }
      else { const o = k.slice(2).split('-').find(i => i !== uid); label = '@' + DB.users[o].name; }
      out.push({ type: 'msg', key: k, label, text: m.t.slice(0, 120), u: DB.users[m.u] ? DB.users[m.u].name : 'Unbekannt' });
      if (out.length >= 40) break;
    }
    if (out.length >= 40) break;
  }
  res.json({ results: out.slice(0, 40) });
});

app.use('/api', (req, res) => res.status(404).json({ error: 'Nicht gefunden.' }));
app.use((err, req, res, next) => res.status(400).json({ error: 'Ungültige Anfrage.' }));

/* ---------- Start ---------- */
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 32 * 1024 });
wss.on('connection', ws => {
  let uid = null, cnt = 0, t0 = Date.now();
  const timer = setTimeout(() => { if (!uid) ws.close(); }, 5000);
  ws.on('message', raw => {
    const n = Date.now(); if (n - t0 > 10000) { t0 = n; cnt = 0; } if (++cnt > 80) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!uid) {
      const s = m.t === 'auth' && DB.sessions[h(String(m.token))];
      if (!s || s.exp < n || !DB.users[s.uid]) return ws.close();
      uid = s.uid; const first = !clients.has(uid);
      if (first) clients.set(uid, new Set()); clients.get(uid).add(ws);
      if (first) broadcastUser(uid);
      return send(ws, { t: 'ready' });
    }
    handle(ws, uid, m);
  });
  ws.on('close', () => {
    clearTimeout(timer); if (!uid) return;
    vleave(ws, uid);
    const set = clients.get(uid); set.delete(ws);
    if (!set.size) { clients.delete(uid); broadcastUser(uid); }
  });
});
server.listen(PORT, () => console.log(`ORBIT läuft auf http://localhost:${PORT}` + (mailer ? '' : '  (DEV-Modus: Codes erscheinen in dieser Konsole)')));
