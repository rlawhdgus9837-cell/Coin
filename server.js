const fs = require('fs');
const path = require('path');
const http = require('http');
const express = require('express');
const cors = require('cors');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

let db = { players: {}, chat: [] };
try {
  if (fs.existsSync(DB_FILE)) {
    db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
    db.players = db.players || {};
    db.chat = db.chat || [];
  }
} catch (e) {
  console.error('Failed to load db.json:', e.message);
}

function saveDb() {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2), 'utf8');
  } catch (e) {
    console.error('Failed to save db.json:', e.message);
  }
}

function getRankings() {
  return Object.values(db.players)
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
  res.json({ ok: true, online: Object.keys(getOnlineSnapshot()).length, totalPlayers: Object.keys(db.players).length });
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
        // Generate shared 35-tick duel path on the server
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

server.listen(PORT, () => {
  console.log(`Crypto Core Tycoon Multiplayer Server listening on http://localhost:${PORT}`);
});
