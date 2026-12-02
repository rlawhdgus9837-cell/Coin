const fs = require('fs');
const crypto = require('crypto');
const path = require('path');
const http = require('http');
const express = require('express');
const cors = require('cors');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const FIREBASE_DB_URL = (process.env.FIREBASE_DB_URL || '').replace(/\/$/, '');
const DATABASE_URL = process.env.DATABASE_URL || '';

const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

function freshGuildState() {
  const now = Math.floor(Date.now() / 1000);
  return {
    round: Math.floor(now / 259200),
    guilds: [],
    memberships: {},
    memberMine: {},
    checkins: {},
    medals: {},
    winners: {},
    stone: {},
    receipts: {}
  };
}

let db = { players: {}, chat: [], guildState: freshGuildState(), accounts: {}, authSecret: '' };
let pgPool = null;
let saveQueued = null;

async function initPersistence() {
  if (DATABASE_URL) {
    try {
      const { Pool } = require('pg');
      pgPool = new Pool({
        connectionString: DATABASE_URL,
        ssl: DATABASE_URL.includes('localhost') ? false : { rejectUnauthorized: false }
      });
      await pgPool.query('CREATE TABLE IF NOT EXISTS cct_store (id TEXT PRIMARY KEY, data JSONB NOT NULL)');
      const res = await pgPool.query("SELECT data FROM cct_store WHERE id = 'main'");
      if (res.rows[0]?.data) {
        const d = res.rows[0].data;
        db = { players: d.players || {}, chat: d.chat || [], guildState: d.guildState || freshGuildState(), accounts: d.accounts || {}, authSecret: d.authSecret || '' };
      }
      console.log('Loaded persistent state from PostgreSQL');
      return;
    } catch (e) {
      console.error('PostgreSQL init error:', e.message);
    }
  }

  if (FIREBASE_DB_URL) {
    try {
      const r = await fetch(`${FIREBASE_DB_URL}/cct_store.json`);
      if (r.ok) {
        const remote = await r.json();
        if (remote && typeof remote === 'object') {
          db = {
            players: remote.players || {},
            chat: Array.isArray(remote.chat) ? remote.chat : Object.values(remote.chat || {}),
            guildState: remote.guildState || freshGuildState(),
            accounts: remote.accounts || {},
            authSecret: remote.authSecret || ''
          };
        }
        console.log('Loaded persistent state from Firebase RTDB');
        return;
      }
    } catch (e) {
      console.error('Firebase RTDB init error:', e.message);
    }
  }

  try {
    if (fs.existsSync(DB_FILE)) {
      const local = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
      db = { players: local.players || {}, chat: local.chat || [], guildState: local.guildState || freshGuildState(), accounts: local.accounts || {}, authSecret: local.authSecret || '' };
    }
  } catch (e) {
    console.error('Local db.json load error:', e.message);
  }
}

async function flushDb() {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(db), 'utf8');
  } catch {}
  if (pgPool) {
    try {
      await pgPool.query(
        "INSERT INTO cct_store (id, data) VALUES ('main', $1::jsonb) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data",
        [JSON.stringify(db)]
      );
    } catch (e) {
      console.error('PostgreSQL save error:', e.message);
    }
  }
  if (FIREBASE_DB_URL) {
    try {
      await fetch(`${FIREBASE_DB_URL}/cct_store.json`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(db)
      });
    } catch (e) {
      console.error('Firebase RTDB save error:', e.message);
    }
  }
}

function sanitizeLegacyPlayers() {
  let changed = false;
  for (const [uid, p] of Object.entries(db.players || {})) {
    if (!p || (!p.title && !(p.wealth > 0))) {
      delete db.players[uid];
      changed = true;
    }
  }
  if (changed) saveDb();
}

function sanitizeLegacyAiGuilds() {
  const gs = db.guildState;
  if (!gs || !Array.isArray(gs.guilds)) return;
  const legacyIds = new Set(
    gs.guilds
      .filter(g => (g.id === 1 && g.name === '달빛 채굴단') || (g.id === 2 && g.name === '비트 원정대'))
      .map(g => g.id)
  );
  if (legacyIds.size === 0) return;
  gs.guilds = gs.guilds.filter(g => !legacyIds.has(g.id));
  for (const [uid, gid] of Object.entries(gs.memberships || {})) {
    if (legacyIds.has(gid)) delete gs.memberships[uid];
  }
  saveDb();
}

function saveDb() {
  if (saveQueued) return;
  saveQueued = setTimeout(() => {
    saveQueued = null;
    flushDb();
  }, 1000);
}

function getRankings() {
  return Object.values(db.players)
    .filter(p => p && (p.title || (p.wealth || 0) > 0))
    .sort((a, b) => (b.wealth || 0) - (a.wealth || 0))
    .slice(0, 100);
}

function getOnlineSnapshot() {
  const now = Date.now();
  const out = {};
  for (const [uid, p] of Object.entries(db.players)) {
    if (now - (p.lastSeen || 0) < 40000) out[uid] = p;
  }
  return out;
}

function guildRoster(gs, guildId, myUid, day) {
  const g = gs.guilds.find(x => x.id === guildId);
  if (!g) return [];
  const list = [];
  for (const [uid, gid] of Object.entries(gs.memberships || {})) {
    if (gid !== guildId) continue;
    const p = db.players[uid];
    const isOnline = (Date.now() - (p?.lastSeen || 0)) < 40000;
    list.push({
      uid,
      nickname: p?.name || '센터장',
      leader: g.leaderUid ? g.leaderUid === uid : list.length === 0,
      me: uid === myUid,
      online: isOnline,
      present: gs.checkins?.[uid] === day
    });
  }
  return list;
}

function handleGuildApi(req, res) {
  const gs = (db.guildState ||= freshGuildState());
  const now = Math.floor(Date.now() / 1000);
  const round = Math.floor(now / 259200);
  const day = Math.floor((now + 32400) / 86400);

  if (gs.round !== round) {
    const winners = gs.guilds.filter(g => (g.total || 0) >= 150).map(g => g.id);
    gs.winners[gs.round] = winners;
    for (const [uid, gid] of Object.entries(gs.memberships || {})) {
      if (winners.includes(gid) && (gs.memberMine?.[uid] || 0) > 0) {
        (gs.medals[uid] ||= []).unshift(gs.round);
      }
    }
    gs.memberMine = {};
    for (const g of gs.guilds) g.total = 0;
    gs.round = round;
    saveDb();
  }

  const uid = String(req.headers['x-guild-device'] || req.body?.uid || 'anon');
  const nick = decodeURIComponent(String(req.headers['x-guild-nickname'] || '')).trim().slice(0, 12);
  if (nick && uid !== 'anon' && db.players[uid]) {
    db.players[uid].name = nick;
  }

  if (req.query.profile) {
    const gid = Number(req.query.profile);
    const guild = gs.guilds.find(g => g.id === gid);
    const members = guild ? guildRoster(gs, gid, uid, day).map(r => ({ name: r.nickname, leader: r.leader, online: r.online })) : [];
    return res.json({
      guild: guild ? { ...guild, members: members.length } : null,
      members
    });
  }

  const data = req.body || {};
  let notice = '', filled = null, donated = null;
  const totalAll = () => gs.guilds.reduce((a, g) => a + (g.total || 0), 0);
  const cost = n => Array.from({ length: n }, (_, i) => Math.ceil(100 * 1.21 ** Math.min(totalAll() + i, 150) * 1.01 ** Math.max(totalAll() + i - 150, 0))).reduce((a, v) => a + v, 0);

  if (data.action === 'create' && !gs.memberships[uid] && data.name && !gs.guilds.some(g => g.name === data.name)) {
    const newId = gs.guilds.reduce((m, g) => Math.max(m, g.id || 0), 0) + 1;
    gs.guilds.push({ id: newId, name: String(data.name).slice(0, 14), badge: data.badge || 'btc', leaderUid: uid, total: 0 });
    gs.memberships[uid] = newId;
    notice = '새 길드를 창설했습니다!';
    saveDb();
  } else if (data.action === 'join' && !gs.memberships[uid] && gs.guilds.some(g => g.id === Number(data.guild))) {
    const gid = Number(data.guild);
    const curCount = Object.values(gs.memberships || {}).filter(id => id === gid).length;
    if (curCount >= 20) {
      notice = '길드 정원(20명)이 가득 찼습니다!';
    } else {
      gs.memberships[uid] = gid;
      notice = '길드에 가입했습니다!';
      saveDb();
    }
  }

  const myGid = gs.memberships[uid] || 0;
  const team = gs.guilds.find(g => g.id === myGid);

  if (team && data.action === 'checkin') {
    gs.checkins[uid] = day;
    saveDb();
  }
  if (team && data.action === 'donate') {
    const curStone = gs.stone[myGid] || 0;
    donated = !!gs.receipts[data.id] || curStone + data.qty <= 100;
    if (donated && !gs.receipts[data.id]) {
      gs.stone[myGid] = curStone + data.qty;
      gs.receipts[data.id] = true;
      saveDb();
    }
  }
  if (team && (data.action === 'buy' || data.action === 'mine_hash')) {
    const qty = Math.max(1, Number(data.qty) || 1);
    filled = !!gs.receipts[data.id] || totalAll() + qty <= 300;
    if (filled && !gs.receipts[data.id]) {
      team.total = (team.total || 0) + qty;
      gs.memberMine[uid] = (gs.memberMine[uid] || 0) + qty;
      gs.receipts[data.id] = true;
      saveDb();
    }
  }

  const resGuilds = gs.guilds.map(g => {
    const mCount = Object.values(gs.memberships || {}).filter(id => id === g.id).length;
    return {
      ...g,
      members: mCount,
      mine: g.id === myGid ? (gs.memberMine[uid] || 0) : 0,
      total: g.total || 0
    };
  });

  res.json({
    round,
    finishedRound: req.query.results ? Number(req.query.results) : null,
    winners: gs.winners[req.query.results] || [],
    quotes: { 1: cost(1), 5: cost(5), 25: cost(25) },
    end: (round + 1) * 259200,
    stock: 300,
    guild: myGid,
    guilds: resGuilds,
    roster: myGid ? guildRoster(gs, myGid, uid, day) : [],
    day,
    checked: gs.checkins[uid] === day,
    stone: myGid ? (gs.stone[myGid] || 0) : 0,
    medals: gs.medals[uid] || [],
    filled,
    donated,
    notice
  });
}

const app = express();
app.use(cors());
app.use(express.json({ limit: '512kb' }));
app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (req, res) => {
  const pubIdx = path.join(__dirname, 'public', 'index.html');
  const rootIdx = path.join(__dirname, 'index.html');
  if (fs.existsSync(pubIdx)) return res.sendFile(pubIdx);
  if (fs.existsSync(rootIdx)) return res.sendFile(rootIdx);
  res.status(404).send('index.html not found');
});

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    persistentDb: pgPool ? 'postgres' : FIREBASE_DB_URL ? 'firebase' : 'local_file',
    online: Object.keys(getOnlineSnapshot()).length,
    totalPlayers: Object.keys(db.players).length,
    totalGuilds: (db.guildState?.guilds || []).length
  });
});

app.get('/api/ranking', (req, res) => {
  res.json({ rankings: getRankings(), online: getOnlineSnapshot() });
});

app.post('/api/player/sync', (req, res) => {
  const p = req.body;
  if (!p || !p.uid) return res.status(400).json({ error: 'uid required' });
  db.players[p.uid] = { ...db.players[p.uid], ...p, lastSeen: Date.now() };
  saveDb();
  res.json({ ok: true, rankings: getRankings(), online: getOnlineSnapshot() });
});


function getAuthSecret() {
  if (process.env.AUTH_SECRET) return process.env.AUTH_SECRET;
  if (!db.authSecret) {
    db.authSecret = crypto.randomBytes(32).toString('hex');
    saveDb();
  }
  return db.authSecret;
}

function hashPassword(pw, salt) {
  const s = salt || crypto.randomBytes(16).toString('hex');
  const h = crypto.scryptSync(String(pw), s, 64).toString('hex');
  return { salt: s, hash: h };
}

function verifyPassword(pw, salt, expectedHex) {
  try {
    const h = crypto.scryptSync(String(pw), salt, 64);
    const e = Buffer.from(expectedHex, 'hex');
    return h.length === e.length && crypto.timingSafeEqual(h, e);
  } catch {
    return false;
  }
}

function signToken(unameLower, uid) {
  const payload = Buffer.from(JSON.stringify({ u: unameLower, uid, iat: Date.now() })).toString('base64url');
  const sig = crypto.createHmac('sha256', getAuthSecret()).update(payload).digest('base64url');
  return `${payload}.${sig}`;
}

function verifyToken(token) {
  if (!token || typeof token !== 'string' || !token.includes('.')) return null;
  const [payload, sig] = token.split('.');
  const expected = crypto.createHmac('sha256', getAuthSecret()).update(payload).digest('base64url');
  try {
    const a = Buffer.from(sig);
    const b = Buffer.from(expected);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
    return JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
}

app.post('/api/auth/register', (req, res) => {
  const { username, password, guestUid, saveData } = req.body || {};
  const cleanName = String(username || '').trim();
  const unameLower = cleanName.toLowerCase();
  if (!/^[a-zA-Z0-9가-힣_]{2,16}$/.test(cleanName)) {
    return res.status(400).json({ error: '아이디는 2~16자의 영문, 숫자, 한글, _ 만 사용할 수 있습니다.' });
  }
  if (!password || String(password).length < 4) {
    return res.status(400).json({ error: '비밀번호는 4자 이상으로 설정해 주세요.' });
  }
  db.accounts = db.accounts || {};
  if (db.accounts[unameLower]) {
    return res.status(409).json({ error: '이미 사용 중인 아이디입니다.' });
  }
  // Link existing guestUid if present so existing player ranking/guild records are preserved!
  const uid = (guestUid && typeof guestUid === 'string' && guestUid.startsWith('u_') && !Object.values(db.accounts).some(a => a.uid === guestUid))
    ? guestUid
    : 'u_' + crypto.randomBytes(6).toString('hex');
  const { salt, hash } = hashPassword(password);
  db.accounts[unameLower] = {
    username: cleanName,
    salt,
    hash,
    uid,
    saveData: saveData || null,
    createdAt: Date.now(),
    updatedAt: Date.now()
  };
  saveDb();
  const token = signToken(unameLower, uid);
  res.json({ ok: true, username: cleanName, uid, token, saveData: db.accounts[unameLower].saveData });
});

app.post('/api/auth/login', (req, res) => {
  const { username, password } = req.body || {};
  const unameLower = String(username || '').trim().toLowerCase();
  const acct = (db.accounts || {})[unameLower];
  if (!acct || !verifyPassword(password || '', acct.salt, acct.hash)) {
    return res.status(401).json({ error: '아이디 또는 비밀번호가 올바르지 않습니다.' });
  }
  const token = signToken(unameLower, acct.uid);
  res.json({ ok: true, username: acct.username, uid: acct.uid, token, saveData: acct.saveData || null });
});

app.post('/api/auth/save', (req, res) => {
  const { token, saveData } = req.body || {};
  const decoded = verifyToken(token);
  if (!decoded) return res.status(401).json({ error: '로그인이 만료되었습니다.' });
  const acct = (db.accounts || {})[decoded.u];
  if (!acct) return res.status(404).json({ error: '계정을 찾을 수 없습니다.' });
  if (saveData && typeof saveData === 'object') {
    acct.saveData = saveData;
    acct.updatedAt = Date.now();
    saveDb();
  }
  res.json({ ok: true, updatedAt: acct.updatedAt });
});

app.get('/api/auth/session', (req, res) => {
  const token = String(req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  const decoded = verifyToken(token);
  if (!decoded) return res.status(401).json({ ok: false });
  const acct = (db.accounts || {})[decoded.u];
  if (!acct) return res.status(401).json({ ok: false });
  res.json({ ok: true, username: acct.username, uid: acct.uid, saveData: acct.saveData || null });
});

app.all('/api/war', handleGuildApi);

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });
let pvpWaiter = null;

function broadcast(obj) {
  const raw = JSON.stringify(obj);
  for (const client of wss.clients) {
    if (client.readyState === 1) client.send(raw);
  }
}

wss.on('connection', (ws) => {
  ws.send(JSON.stringify({
    type: 'init',
    chat: db.chat.slice(-40),
    rankings: getRankings(),
    online: getOnlineSnapshot()
  }));

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }

    if (data.type === 'sync_player' && data.player?.uid) {
      const p = data.player;
      ws.uid = p.uid;
      db.players[p.uid] = { ...db.players[p.uid], ...p, lastSeen: Date.now() };
      saveDb();
      broadcast({ type: 'presence', online: getOnlineSnapshot(), rankings: getRankings() });
    }

    if (data.type === 'chat' && data.msg?.text) {
      const clean = {
        id: data.msg.id || 'c_' + Date.now(),
        uid: String(data.msg.uid || 'anon'),
        name: String(data.msg.name || '센터장').slice(0, 12),
        text: String(data.msg.text).slice(0, 80),
        ts: Date.now()
      };
      db.chat.push(clean);
      if (db.chat.length > 80) db.chat.shift();
      saveDb();
      broadcast({ type: 'chat', msg: clean });
    }

    if (data.type === 'pvp_seek' && data.seeker?.uid) {
      const s = data.seeker;
      if (pvpWaiter && pvpWaiter.uid !== s.uid && Date.now() - pvpWaiter.ts < 30000) {
        const opp = pvpWaiter;
        pvpWaiter = null;
        const paths = [0, 1, 2].map(() => {
          let m = (Math.random() - 0.5) * 2;
          const arr = [100];
          for (let i = 1; i <= 34; i++) {
            m = m * 0.85 + (Math.random() - 0.5) * 1.6;
            arr.push(arr[i - 1] * (1 + (m + Math.random() - 0.5) / 100));
          }
          return arr;
        });
        const match = {
          id: 'pvp_' + Date.now(),
          deal: { paths, hints: ['실시간 PvP 차트 A', '실시간 PvP 차트 B', '실시간 PvP 차트 C'] },
          p1: opp,
          p2: s,
          start: Date.now()
        };
        broadcast({ type: 'pvp_matched', match });
      } else {
        pvpWaiter = { ...s, ts: Date.now() };
      }
    }
  });
});

setInterval(() => {
  broadcast({ type: 'presence', online: getOnlineSnapshot(), rankings: getRankings() });
}, 15000);

initPersistence().then(() => {
  sanitizeLegacyAiGuilds();
  sanitizeLegacyPlayers();
  server.listen(PORT, () => {
    console.log(`Crypto Core Tycoon Server running on port ${PORT}`);
  });
});
