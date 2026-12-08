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

const PERSISTENT_DISK_PATH = process.env.DATA_DIR || (fs.existsSync('/var/data') ? '/var/data' : '');
const DATA_DIR = PERSISTENT_DISK_PATH || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
let lastSavedAt = 0;
function getStorageMode() {
  if (pgPool) return 'postgres';
  if (FIREBASE_DB_URL) return 'firebase';
  if (PERSISTENT_DISK_PATH) return 'persistent_disk';
  return 'ephemeral_local';
}

function freshGuildState() {
  const now = Math.floor(Date.now() / 1000);
  return {
    round: Math.floor(now / 259200),
    guilds: [],
    memberships: {},
    memberMine: {},
    officers: {},
    guildVault: {},
    memberContrib: {},
    guildRatings: {},
    guildWar: null,
    checkins: {},
    medals: {},
    winners: {},
    stone: {},
    receipts: {}
  };
}

const ADMIN_KEY = process.env.ADMIN_KEY || 'coin-admin-2026';
function freshPolymarket() {
  return {
    markets: [
      { id: 'btc_100k', tag: '크립토 거시', question: '1월 안에 비트코인(BTC)이 $100,000을 돌파할까요?', deadline: '2027-01-31 마감', status: 'open', outcome: null, yesPool: 14, noPool: 16, bets: {} },
      { id: 'fed_rate', tag: '미국 연준', question: '다음 FOMC에서 미국 기준금리를 인하할까요?', deadline: '2026-12-20 마감', status: 'open', outcome: null, yesPool: 10, noPool: 20, bets: {} },
      { id: 'eth_etf', tag: '월스트리트', question: '이더리움 현물 ETF 이번 주 순유입이 플러스를 기록할까요?', deadline: '2026-12-15 마감', status: 'open', outcome: null, yesPool: 15, noPool: 10, bets: {} },
      { id: 'kr_etf', tag: '국내 정책', question: '한국 시장에서도 비트코인 현물 ETF 거래가 허용될까요?', deadline: '2027-03-31 마감', status: 'open', outcome: null, yesPool: 8, noPool: 22, bets: {} },
      { id: 'x_doge', tag: '빅테크', question: '일론 머스크의 X(트위터)가 도지코인 결제를 정식 도입할까요?', deadline: '2027-02-28 마감', status: 'open', outcome: null, yesPool: 7, noPool: 23, bets: {} },
      { id: 'nvda_earn', tag: '글로벌 증시', question: '엔비디아 다음 분기 실적이 시장 예상치를 상회할까요?', deadline: '2027-01-25 마감', status: 'open', outcome: null, yesPool: 18, noPool: 12, bets: {} }
    ]
  };
}
let db = { players: {}, chat: [], guildState: freshGuildState(), accounts: {}, authSecret: '', polymarket: freshPolymarket(), customCoins: [], coreMarket: { orders: [], trades: [], pendingPayouts: {}, lastPrice: 12 }, meta: {} };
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
        db = { players: d.players || {}, chat: d.chat || [], guildState: d.guildState || freshGuildState(), accounts: d.accounts || {}, authSecret: d.authSecret || '', polymarket: d.polymarket?.markets ? d.polymarket : freshPolymarket(), customCoins: Array.isArray(d.customCoins) ? d.customCoins : [], coreMarket: d.coreMarket || { orders: [], trades: [], pendingPayouts: {}, lastPrice: 12 }, meta: d.meta || {} };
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
            authSecret: remote.authSecret || '',
            polymarket: remote.polymarket?.markets ? remote.polymarket : freshPolymarket(),
            customCoins: Array.isArray(remote.customCoins) ? remote.customCoins : [],
            coreMarket: remote.coreMarket || { orders: [], trades: [], pendingPayouts: {}, lastPrice: 12 },
            meta: remote.meta || {}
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
      db = { players: local.players || {}, chat: local.chat || [], guildState: local.guildState || freshGuildState(), accounts: local.accounts || {}, authSecret: local.authSecret || '', polymarket: local.polymarket?.markets ? local.polymarket : freshPolymarket(), customCoins: Array.isArray(local.customCoins) ? local.customCoins : [], coreMarket: local.coreMarket || { orders: [], trades: [], pendingPayouts: {}, lastPrice: 12 }, meta: local.meta || {} };
    }
  } catch (e) {
    console.error('Local db.json load error:', e.message);
  }
}

async function flushDb() {
  try {
    const tmpFile = DB_FILE + '.tmp';
    fs.writeFileSync(tmpFile, JSON.stringify(db), 'utf8');
    fs.renameSync(tmpFile, DB_FILE);
    lastSavedAt = Date.now();
  } catch (e) {
    console.error('Local/Disk db.json save error:', e.message);
  }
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
    if (!p || !p.uid || (!p.name && !p.title && !(p.wealth > 0))) {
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
    .filter(p => p && p.uid && (p.name || p.title || (p.wealth || 0) >= 0))
    .sort((a, b) => (b.wealth || 0) - (a.wealth || 0) || (b.lastSeen || 0) - (a.lastSeen || 0))
    .slice(0, 500);
}

function backfillPlayersFromAccounts() {
  let changed = false;
  for (const acct of Object.values(db.accounts || {})) {
    if (!acct || !acct.uid) continue;
    const sd = acct.saveData || {};
    const existing = db.players[acct.uid];
    const sdWealth = Math.floor(Number(sd.usd || 0));
    const nick = (sd.nickname && sd.nickname !== '초보 센터장') ? sd.nickname : (acct.username || (existing?.name && existing.name !== '초보 센터장' ? existing.name : ('채굴러' + (100 + Math.floor(Math.random() * 900)))));
    if (!existing) {
      db.players[acct.uid] = {
        uid: acct.uid,
        name: nick,
        wealth: Math.max(0, sdWealth),
        eraIndex: sd.eraIndex || 0,
        title: existing?.title || '2010년 · 비트코인 & 도지 태동기',
        titleId: sd.equippedTitle || 'genesis',
        equippedTitle: existing?.equippedTitle || '제네시스 블록',
        hash: 0,
        arenaRating: sd.arena?.rating || 1000,
        defenseStage: Number(sd.defenseStage ?? ((sd.eraIndex || 0) * 2)) || 0,
        guildId: 0,
        lastSeen: acct.updatedAt || acct.createdAt || Date.now()
      };
      changed = true;
    } else if (!existing.name || existing.name === '센터장') {
      existing.name = nick;
      changed = true;
    }
  }
  if (changed) saveDb();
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
  const offList = Array.isArray(gs.officers?.[guildId]) ? gs.officers[guildId] : [];
  const list = [];
  for (const [uid, gid] of Object.entries(gs.memberships || {})) {
    if (gid !== guildId) continue;
    const p = db.players[uid];
    const acc = Object.values(db.accounts || {}).find(a => a.uid === uid);
    const realName = (p?.name && p.name !== '센터장') ? p.name : (gs.memberNames?.[uid] || acc?.nickname || p?.name || '센터장');
    const isOnline = (Date.now() - (p?.lastSeen || 0)) < 40000;
    const isLeader = g.leaderUid ? g.leaderUid === uid : list.length === 0;
    const isOfficer = !isLeader && offList.includes(uid);
    list.push({
      uid,
      nickname: realName,
      leader: isLeader,
      officer: isOfficer,
      role: isLeader ? 'leader' : isOfficer ? 'officer' : 'member',
      hash: Number(p?.hash) || 0,
      contrib: Number(gs.memberContrib?.[uid]) || 0,
      me: uid === myUid,
      online: isOnline,
      present: gs.checkins?.[uid] === day
    });
  }
  return list.sort((a, b) => (b.leader - a.leader) || (b.officer - a.officer) || (b.hash - a.hash));
}

const WAR_DAY_WEIGHTS = [0, 1, 2, 2, 3, 3, 4]; // Day 1..6

function getWarCalendar() {
  const kstDay = Math.floor((Math.floor(Date.now() / 1000) + 32400) / 86400);
  const weekId = Math.floor((kstDay + 3) / 7);
  const dayIndex = ((kstDay + 3) % 7) + 1; // 1..6 = battle days, 7 = settlement day
  return { kstDay, weekId, dayIndex };
}

function ensureGuildRating(gs, gid) {
  gs.guildRatings ||= {};
  return (gs.guildRatings[gid] ||= { rating: 1000, wins: 0, losses: 0 });
}

function syncWeeklyWar(gs) {
  const { weekId, dayIndex } = getWarCalendar();
  gs.guildRatings ||= {};
  if (!gs.guildWar || gs.guildWar.weekId !== weekId) {
    if (gs.guildWar && !gs.guildWar.settled) {
      settleWarWeek(gs, gs.guildWar);
    }
    gs.guildWar = { weekId, matches: [], settled: false, lastScoredDay: 0 };
    saveDb();
  }
  const w = gs.guildWar;
  w.matches = Array.isArray(w.matches) ? w.matches : [];
  // Remove legacy NPC matches or matches with disbanded guilds
  const liveIds = new Set((gs.guilds || []).map(g => g.id));
  const beforeLen = w.matches.length;
  w.matches = w.matches.filter(m => liveIds.has(m.gA) && liveIds.has(m.gB) && !String(m.gB).startsWith('npc_'));
  let changed = w.matches.length !== beforeLen;

  // Dynamic even-pair matching: whenever 2+ unmatched real guilds exist, pair them into a live 1v1 Guild War immediately!
  const matchedIds = new Set();
  for (const m of w.matches) { matchedIds.add(m.gA); matchedIds.add(m.gB); }
  const unmatched = (gs.guilds || [])
    .filter(g => !matchedIds.has(g.id))
    .sort((a, b) => ensureGuildRating(gs, b.id).rating - ensureGuildRating(gs, a.id).rating);
  while (unmatched.length >= 2) {
    const gA = unmatched.shift();
    const gB = unmatched.shift();
    w.matches.push({
      id: 'w_' + weekId + '_' + gA.id + '_' + gB.id,
      gA: gA.id,
      gB: gB.id,
      gAName: gA.name,
      gABadge: gA.badge || 'btc',
      gBName: gB.name,
      gBBadge: gB.badge || 'core',
      dailyScores: { 1: {}, 2: {}, 3: {}, 4: {}, 5: {}, 6: {} },
      dayWinners: {},
      ptsA: 0,
      ptsB: 0,
      claimed: {},
      winnerGid: null
    });
    changed = true;
  }
  if (changed) saveDb();
  const completedUpTo = Math.min(6, dayIndex - 1);
  if (completedUpTo > (w.lastScoredDay || 0)) {
    for (let d = (w.lastScoredDay || 0) + 1; d <= completedUpTo; d++) {
      for (const m of w.matches) {
        const sA = Number(m.dailyScores?.[d]?.[m.gA] || 0);
        const isNpc = String(m.gB).startsWith('npc_');
        const sB = isNpc ? Math.max(40, Math.floor(sA * 0.75) + d * 25) : Number(m.dailyScores?.[d]?.[m.gB] || 0);
        if (isNpc) (m.dailyScores[d] ||= {})[m.gB] = sB;
        const wt = WAR_DAY_WEIGHTS[d] || 1;
        if (sA > sB) { m.dayWinners[d] = m.gA; m.ptsA += wt; }
        else if (sB > sA) { m.dayWinners[d] = m.gB; m.ptsB += wt; }
        else { m.dayWinners[d] = 'draw'; }
      }
    }
    w.lastScoredDay = completedUpTo;
    saveDb();
  }
  if (dayIndex === 7 && !w.settled) {
    settleWarWeek(gs, w);
    saveDb();
  }
  return { weekId, dayIndex, war: w };
}

function settleWarWeek(gs, w) {
  if (!w || w.settled) return;
  for (const m of w.matches) {
    if (!m.dayWinners[6]) {
      const sA = Number(m.dailyScores?.[6]?.[m.gA] || 0);
      const isNpc = String(m.gB).startsWith('npc_');
      const sB = isNpc ? Math.max(40, Math.floor(sA * 0.75) + 6 * 25) : Number(m.dailyScores?.[6]?.[m.gB] || 0);
      if (isNpc) (m.dailyScores[6] ||= {})[m.gB] = sB;
      if (sA > sB) { m.dayWinners[6] = m.gA; m.ptsA += WAR_DAY_WEIGHTS[6]; }
      else if (sB > sA) { m.dayWinners[6] = m.gB; m.ptsB += WAR_DAY_WEIGHTS[6]; }
      else m.dayWinners[6] = 'draw';
    }
    const isNpc = String(m.gB).startsWith('npc_');
    const rA = ensureGuildRating(gs, m.gA);
    if (m.ptsA >= m.ptsB) {
      m.winnerGid = m.gA;
      rA.rating += 50; rA.wins += 1;
      if (!isNpc) {
        const rB = ensureGuildRating(gs, m.gB);
        rB.rating = Math.max(800, rB.rating - 25); rB.losses += 1;
      }
    } else {
      m.winnerGid = m.gB;
      rA.rating = Math.max(800, rA.rating - 25); rA.losses += 1;
      if (!isNpc) {
        const rB = ensureGuildRating(gs, m.gB);
        rB.rating += 50; rB.wins += 1;
      }
    }
  }
  w.settled = true;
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
  let nick = ''; try { nick = decodeURIComponent(String(req.headers['x-guild-nickname'] || req.headers['x-center-name'] || '')).trim().slice(0, 12); } catch { nick = String(req.headers['x-guild-nickname'] || '').trim().slice(0, 12); }
  if (nick && uid !== 'anon') {
    gs.memberNames ||= {};
    if (nick !== '센터장' || !gs.memberNames[uid]) gs.memberNames[uid] = nick;
    if (db.players[uid] && (nick !== '센터장' || !db.players[uid].name)) db.players[uid].name = nick;
  }

  if (req.query.profile) {
    const gid = Number(req.query.profile);
    const guild = gs.guilds.find(g => g.id === gid);
    const members = guild ? guildRoster(gs, gid, uid, day).map(r => ({ name: r.nickname, leader: r.leader, officer: r.officer, role: r.role, hash: r.hash, online: r.online })) : [];
    return res.json({
      guild: guild ? { ...guild, members: members.length } : null,
      members
    });
  }

  const data = req.body || {};
  let notice = '', filled = null, donated = null;
  const totalAll = () => gs.guilds.reduce((a, g) => a + (g.total || 0), 0);
  const cost = n => Array.from({ length: n }, (_, i) => Math.ceil(100 * 1.21 ** Math.min(totalAll() + i, 150) * 1.01 ** Math.max(totalAll() + i - 150, 0))).reduce((a, v) => a + v, 0);

  gs.leaveCooldowns ||= {};
  gs.applicants ||= {};
  const cdUntil = Number(gs.leaveCooldowns[uid] || 0);
  const cdRemMs = Math.max(0, cdUntil - Date.now());
  const fmtCd = (ms) => {
    const h = Math.floor(ms / 3600000);
    const m = Math.ceil((ms % 3600000) / 60000);
    return h > 0 ? `${h}시간 ${m}분` : `${m}분`;
  };

  if (data.action === 'create' && !gs.memberships[uid] && data.name && !gs.guilds.some(g => g.name === data.name)) {
    if (cdRemMs > 0) {
      notice = `길드 탈퇴 후 24시간 동안 창설·가입이 제한됩니다. (남은 시간: ${fmtCd(cdRemMs)})`;
    } else {
      const newId = gs.guilds.reduce((m, g) => Math.max(m, g.id || 0), 0) + 1;
      gs.guilds.push({ id: newId, name: String(data.name).slice(0, 14), badge: data.badge || 'btc', leaderUid: uid, joinMode: 'open', total: 0 });
      gs.memberships[uid] = newId;
      notice = '새 길드를 창설했습니다!';
      syncWeeklyWar(gs);
      flushDb().catch(() => {});
      try { broadcast({ type: 'guild_updated' }); } catch {}
    }
  } else if ((data.action === 'join' || data.action === 'apply') && !gs.memberships[uid] && gs.guilds.some(g => g.id === Number(data.guild))) {
    const gid = Number(data.guild);
    const targetG = gs.guilds.find(g => g.id === gid);
    const curCount = Object.values(gs.memberships || {}).filter(id => id === gid).length;
    if (cdRemMs > 0) {
      notice = `길드 탈퇴 후 24시간 동안 재가입할 수 없습니다. (남은 시간: ${fmtCd(cdRemMs)})`;
    } else if (curCount >= 20) {
      notice = '길드 정원(20명)이 가득 찼습니다!';
    } else if (targetG && targetG.joinMode === 'approval') {
      const list = (gs.applicants[gid] ||= []);
      if (!list.some(a => a.uid === uid)) {
        list.push({ uid, name: gs.memberNames?.[uid] || db.players[uid]?.name || nick || '센터장', hash: db.players[uid]?.hash || 0, ts: Date.now() });
        notice = '가입 신청을 보냈습니다. 길드장 승인을 기다려 주세요.';
        flushDb().catch(() => {});
        try { broadcast({ type: 'guild_updated' }); } catch {}
      } else {
        notice = '이미 가입 신청 대기 중입니다.';
      }
    } else {
      gs.memberships[uid] = gid;
      for (const arr of Object.values(gs.applicants)) {
        const idx = Array.isArray(arr) ? arr.findIndex(a => a.uid === uid) : -1;
        if (idx !== -1) arr.splice(idx, 1);
      }
      notice = '길드에 가입했습니다!';
      flushDb().catch(() => {});
      try { broadcast({ type: 'guild_updated' }); } catch {}
    }
  }

  const myGid = gs.memberships[uid] || 0;
  const team = gs.guilds.find(g => g.id === myGid);

  if (team && data.action === 'checkin') {
    gs.checkins[uid] = day;
    saveDb();
  }
  if (team && data.action === 'donate_vault') {
    gs.guildVault ||= {};
    gs.memberContrib ||= {};
    const v = (gs.guildVault[myGid] ||= { level: 1, exp: 0, totalUsd: 0 });
    const expAdd = Math.max(1, Math.min(200, Math.floor(Number(data.exp) || 10)));
    const usdAdd = Math.max(0, Number(data.usd) || 0);
    if (!gs.receipts[data.id]) {
      v.exp = (v.exp || 0) + expAdd;
      v.totalUsd = (v.totalUsd || 0) + usdAdd;
      while (v.level < 10) {
        const need = v.level >= 5 ? v.level * v.level * 300 : v.level * v.level * 150;
        if (v.exp < need) break;
        v.exp -= need;
        v.level += 1;
      }
      if (v.level >= 10) v.exp = 0;
      gs.memberContrib[uid] = (gs.memberContrib[uid] || 0) + expAdd;
      gs.receipts[data.id] = true;
      donated = true;
      notice = `🏦 길드 금고에 기부 완료! (+${expAdd} 공헌도)`;
      saveDb();
    } else {
      donated = true;
    }
  }
  if (team && data.action === 'promote' && team.leaderUid === uid) {
    const target = String(data.targetUid || '');
    gs.officers ||= {};
    const offs = (gs.officers[myGid] ||= []);
    if (target && target !== uid && gs.memberships[target] === myGid && !offs.includes(target)) {
      if (offs.length >= 2) {
        notice = '부길드장은 최대 2명까지 임명할 수 있습니다.';
      } else {
        offs.push(target);
        notice = '⭐ 부길드장으로 임명했습니다!';
        saveDb();
      }
    }
  }
  if (team && data.action === 'demote' && team.leaderUid === uid) {
    const target = String(data.targetUid || '');
    gs.officers ||= {};
    if (gs.officers[myGid]) {
      gs.officers[myGid] = gs.officers[myGid].filter(x => x !== target);
      notice = '부길드장을 해임했습니다.';
      saveDb();
    }
  }
  if (team && data.action === 'kick') {
    const target = String(data.targetUid || '');
    const offs = gs.officers?.[myGid] || [];
    const isLeader = team.leaderUid === uid;
    const isOfficer = offs.includes(uid);
    const targetIsLeader = team.leaderUid === target;
    const targetIsOfficer = offs.includes(target);
    if (target && target !== uid && gs.memberships[target] === myGid && !targetIsLeader && (isLeader || (isOfficer && !targetIsOfficer))) {
      delete gs.memberships[target];
      if (gs.officers?.[myGid]) gs.officers[myGid] = gs.officers[myGid].filter(x => x !== target);
      notice = '해당 길드원을 추방했습니다.';
      saveDb();
    }
  }
  if (team && data.action === 'leave') {
    const remaining = Object.entries(gs.memberships || {}).filter(([u, gid]) => gid === myGid && u !== uid).map(([u]) => u);
    delete gs.memberships[uid];
    if (gs.officers?.[myGid]) gs.officers[myGid] = gs.officers[myGid].filter(x => x !== uid);
    if (remaining.length === 0) {
      gs.guilds = gs.guilds.filter(g => g.id !== myGid);
      notice = '길드원이 모두 떠나 길드가 해산되었습니다.';
    } else {
      if (team.leaderUid === uid) {
        const nextOff = (gs.officers?.[myGid] || [])[0];
        team.leaderUid = nextOff || remaining[0];
        if (gs.officers?.[myGid]) gs.officers[myGid] = gs.officers[myGid].filter(x => x !== team.leaderUid);
      }
      notice = '길드에서 탈퇴했습니다. (24시간 후 재가입 가능)';
    }
    gs.leaveCooldowns[uid] = Date.now() + 24 * 3600 * 1000;
    saveDb();
  }
  if (team && data.action === 'set_join_mode' && team.leaderUid === uid) {
    team.joinMode = data.mode === 'approval' ? 'approval' : 'open';
    notice = team.joinMode === 'approval' ? '가입 방식을 [승인제]로 변경했습니다.' : '가입 방식을 [자유 가입]으로 변경했습니다.';
    saveDb();
    try { broadcast({ type: 'guild_updated' }); } catch {}
  }
  if (team && (data.action === 'approve_applicant' || data.action === 'reject_applicant')) {
    const isAuth = team.leaderUid === uid || (gs.officers?.[myGid] || []).includes(uid);
    const target = String(data.targetUid || '');
    if (isAuth && target) {
      const list = (gs.applicants[myGid] ||= []);
      const idx = list.findIndex(a => a.uid === target);
      if (idx !== -1) {
        list.splice(idx, 1);
        if (data.action === 'approve_applicant') {
          const curCount = Object.values(gs.memberships || {}).filter(id => id === myGid).length;
          if (curCount >= 20) {
            notice = '길드 정원(20명)이 가득 찼습니다.';
          } else if (gs.memberships[target]) {
            notice = '해당 유저는 이미 다른 길드에 소속되어 있습니다.';
          } else if (Number(gs.leaveCooldowns?.[target] || 0) > Date.now()) {
            notice = '해당 유저는 24시간 재가입 제한 중입니다.';
          } else {
            gs.memberships[target] = myGid;
            for (const arr of Object.values(gs.applicants)) {
              const i2 = Array.isArray(arr) ? arr.findIndex(a => a.uid === target) : -1;
              if (i2 !== -1) arr.splice(i2, 1);
            }
            notice = '가입 신청을 승인했습니다!';
          }
        } else {
          notice = '가입 신청을 거절했습니다.';
        }
        saveDb();
        try { broadcast({ type: 'guild_updated' }); } catch {}
      }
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

  const warState = syncWeeklyWar(gs);
  if (team && data.action === 'war_score' && warState.dayIndex <= 6) {
    const pts = Math.max(1, Math.min(200, Math.floor(Number(data.pts) || 10)));
    const match = warState.war.matches.find(m => m.gA === myGid || m.gB === myGid);
    if (match && !gs.receipts[data.id]) {
      const d = warState.dayIndex;
      match.dailyScores[d] ||= {};
      match.dailyScores[d][myGid] = (match.dailyScores[d][myGid] || 0) + pts;
      gs.memberContrib ||= {};
      gs.memberContrib[uid] = (gs.memberContrib[uid] || 0) + pts;
      gs.receipts[data.id] = true;
      notice = `⚔️ 길드전 점수 +${pts}점 기여 완료!`;
      saveDb();
    }
  }
  let warReward = null;
  if (team && data.action === 'war_claim' && warState.dayIndex === 7) {
    const match = warState.war.matches.find(m => m.gA === myGid || m.gB === myGid);
    if (match && !match.claimed?.[uid]) {
      match.claimed ||= {};
      match.claimed[uid] = true;
      const won = match.winnerGid === myGid;
      warReward = won ? { won: true, poly: 150, trophies: 30, gems: 500, core: 15, usd: 15000000 } : { won: false, poly: 40, trophies: 8, gems: 150, core: 3, usd: 3000000 };
      notice = won ? '🏆 주간 길드전 승리 보상 수령 완료!' : '주간 길드전 참여 보상 수령 완료';
      saveDb();
    }
  }
  const resGuilds = gs.guilds.map(g => {
    const mCount = Object.values(gs.memberships || {}).filter(id => id === g.id).length;
    return {
      ...g,
      joinMode: g.joinMode || 'open',
      level: (gs.guildVault?.[g.id]?.level || 1),
      members: mCount,
      mine: g.id === myGid ? (gs.memberMine[uid] || 0) : 0,
      total: g.total || 0,
      rating: ensureGuildRating(gs, g.id).rating,
      wins: ensureGuildRating(gs, g.id).wins,
      losses: ensureGuildRating(gs, g.id).losses
    };
  });

  const finalGid = gs.memberships[uid] || 0;
  res.json({
    _source: 'server',
    round,
    finishedRound: req.query.results ? Number(req.query.results) : null,
    winners: gs.winners[req.query.results] || [],
    quotes: { 1: cost(1), 5: cost(5), 25: cost(25) },
    end: (round + 1) * 259200,
    stock: 300,
    guild: finalGid,
    guilds: resGuilds,
    leaveCooldownUntil: Number(gs.leaveCooldowns?.[uid] || 0),
    myAppliedGids: Object.entries(gs.applicants || {}).filter(([, arr]) => Array.isArray(arr) && arr.some(a => a.uid === uid)).map(([gid]) => Number(gid)),
    applicants: (finalGid && team && (team.leaderUid === uid || (gs.officers?.[finalGid] || []).includes(uid))) ? (gs.applicants?.[finalGid] || []) : [],
    roster: finalGid ? guildRoster(gs, finalGid, uid, day) : [],
    day,
    checked: gs.checkins[uid] === day,
    stone: myGid ? (gs.stone[myGid] || 0) : 0,
    vault: (finalGid && gs.guildVault?.[finalGid]) ? gs.guildVault[finalGid] : { level: 1, exp: 0, totalUsd: 0 },
    war: (() => {
      const m = warState.war.matches.find(x => x.gA === finalGid || x.gB === finalGid);
      if (!m) return { weekId: warState.weekId, dayIndex: warState.dayIndex, weights: WAR_DAY_WEIGHTS, match: null };
      const isA = m.gA === finalGid;
      const oppId = isA ? m.gB : m.gA;
      const oppGuild = gs.guilds.find(x => x.id === oppId);
      const d = Math.min(6, warState.dayIndex);
      const myToday = Number(m.dailyScores?.[d]?.[finalGid] || 0);
      const isNpc = String(oppId).startsWith('npc_');
      const oppToday = isNpc ? Math.max(20, Math.floor(myToday * 0.72) + d * 15) : Number(m.dailyScores?.[d]?.[oppId] || 0);
      return {
        weekId: warState.weekId,
        dayIndex: warState.dayIndex,
        dayWeight: WAR_DAY_WEIGHTS[warState.dayIndex] || 0,
        weights: WAR_DAY_WEIGHTS,
        myPts: isA ? m.ptsA : m.ptsB,
        oppPts: isA ? m.ptsB : m.ptsA,
        myToday,
        oppToday,
        oppName: oppGuild ? oppGuild.name : m.gBName,
        oppBadge: oppGuild ? oppGuild.badge : m.gBBadge,
        dayWinners: m.dayWinners,
        settled: warState.war.settled,
        won: m.winnerGid === finalGid,
        claimed: !!m.claimed?.[uid],
        warReward
      };
    })(),
    medals: gs.medals[uid] || [],
    filled,
    donated,
    notice
  });
}

const app = express();
const corsOpts = {
  origin: true,
  credentials: true,
  methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['Content-Type', 'Authorization', 'X-Guild-Device', 'X-Guild-Nickname', 'X-Center-Name']
};
app.use(cors(corsOpts));
app.options('*', cors(corsOpts));
app.use(express.json({ limit: '512kb' }));
app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (req, res) => {
  const rootIdx = path.join(__dirname, 'index.html');
  const pubIdx = path.join(__dirname, 'public', 'index.html');
  if (fs.existsSync(rootIdx)) return res.sendFile(rootIdx);
  if (fs.existsSync(pubIdx)) return res.sendFile(pubIdx);
  res.status(404).send('index.html not found');
});

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    persistentDb: pgPool ? 'postgres' : FIREBASE_DB_URL ? 'firebase' : 'local_file',
    online: Object.keys(getOnlineSnapshot()).length,
    totalPlayers: Object.keys(db.players).length,
    totalGuilds: (db.guildState?.guilds || []).length, storageMode: getStorageMode(), dataDir: DATA_DIR, totalAccounts: Object.keys(db.accounts || {}).length, lastSavedAt
  });
});


app.get('/delete-account', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>계정 및 데이터 삭제 안내 - 크립토 코어 타이쿤</title>
  <style>body{font-family:-apple-system,BlinkMacSystemFont,sans-serif;max-width:740px;margin:0 auto;padding:28px 18px;background:#0b1220;color:#e2e8f0;line-height:1.7}h1{color:#fde047;font-size:22px}h2{color:#7dd3fc;font-size:16px;margin-top:24px}p,li{color:#cbd5e1;font-size:14px}.box{background:#111827;border:1px solid #1e293b;border-radius:12px;padding:16px;margin-top:16px}</style></head><body>
  <h1>계정 및 데이터 삭제 요청 안내</h1>
  <div class="box"><p>크립토 코어 타이쿤의 계정 및 서버에 저장된 모든 게임 데이터(닉네임, 클라우드 세이브, 랭킹·길드 기록)의 삭제를 원하시면 아래 절차로 요청하실 수 있습니다.</p></div>
  <h2>삭제 요청 방법</h2>
  <ol><li>게임 내 [설정] 화면에서 로그아웃 후 로컬 데이터를 초기화할 수 있습니다.</li><li>서버에 저장된 계정 및 랭킹 기록의 영구 삭제는 Google Play 스토어 등록 개발자 이메일로 <b>[계정 삭제 요청] + 게임 아이디</b>를 보내주시면 영업일 기준 7일 이내에 완전히 삭제합니다.</li></ol>
  <h2>삭제되는 데이터</h2>
  <ul><li>계정 아이디 및 인증 정보</li><li>서버 저장 게임 진행도, 랭킹, 길드 및 이벤트 참여 기록</li></ul>
  </body></html>`);
});

app.get('/privacy', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>개인정보처리방침 · CRYPTO CORE TYCOON</title>
  <style>
    body{margin:0;padding:24px 16px;background:#060a14;color:#e2e8f0;font-family:-apple-system,BlinkMacSystemFont,'Noto Sans KR',sans-serif;line-height:1.7}
    .wrap{max-width:680px;margin:0 auto;background:#0d1424;border:1px solid #26344d;border-radius:14px;padding:24px}
    h1{font-size:20px;color:#fbbf24;margin:0 0 8px}
    h2{font-size:15px;color:#38bdf8;margin:20px 0 8px}
    p,li{font-size:13.5px;color:#cbd5e1}
    ul{padding-left:20px;margin:6px 0}
    .notice{background:#111c33;border:1px solid #334155;border-radius:10px;padding:12px 14px;margin-top:16px;font-size:13px;color:#fde68a}
  </style>
</head>
<body>
  <div class="wrap">
    <h1>CRYPTO CORE TYCOON 개인정보처리방침</h1>
    <p>시행일: 2026년 12월 3일</p>
    <div class="notice">본 게임은 실제 암호화폐 채굴·거래·현금화 기능이 전혀 없는 <b>가상 타이쿤 시뮬레이션 게임</b>입니다. 게임 내 재화(원화, 코인, 보석, $CORE 등)는 실제 금전적 가치가 없습니다.</div>
    <h2>1. 수집하는 정보</h2>
    <ul>
      <li><b>계정 연동 시</b>: 사용자가 직접 입력한 아이디, 암호화(해시)된 비밀번호, 게임 닉네임</li>
      <li><b>게임 진행 데이터</b>: 게임 세이브 데이터, 랭킹 점수, 길드 소속 및 실시간 채팅 기록</li>
      <li>게스트 모드로 플레이할 경우 개인식별정보 없이 기기 내부(localStorage)에만 저장됩니다.</li>
    </ul>
    <h2>2. 정보의 이용 목적</h2>
    <ul>
      <li>기기 간 게임 진행 데이터 동기화 및 계정 로그인 유지</li>
      <li>실시간 글로벌 랭킹, 주간 길드전, 유저 간 채팅 등 멀티플레이 기능 제공</li>
    </ul>
    <h2>3. 보관 기간 및 계정 삭제(탈퇴) 방법</h2>
    <p>이용자는 언제든지 앱 또는 웹 게임 내 <b>[설정 &gt; 계정 탈퇴 및 데이터 삭제]</b> 메뉴에서 비밀번호 확인 후 계정과 모든 서버 저장 데이터(세이브·랭킹·길드 소속)를 즉시 영구 삭제할 수 있습니다.</p>
    <h2>4. 제3자 제공</h2>
    <p>수집된 정보는 법령상 요구가 있는 경우를 제외하고 외부 제3자에게 판매하거나 제공하지 않습니다.</p>
  </div>
</body>
</html>`);
});

const _rateMap = new Map();
const _idempMap = new Map();
function checkRateLimit(key, minMs = 450) {
  const now = Date.now();
  const prev = _rateMap.get(key) || 0;
  if (now - prev < minMs) return false;
  _rateMap.set(key, now);
  if (_rateMap.size > 5000) {
    for (const [k, ts] of _rateMap) { if (now - ts > 60000) _rateMap.delete(k); }
  }
  return true;
}
function getIdemp(key) {
  if (!key) return null;
  const hit = _idempMap.get(key);
  if (!hit) return null;
  if (Date.now() - hit.ts > 60000) { _idempMap.delete(key); return null; }
  return hit.res;
}
function setIdemp(key, resObj) {
  if (!key) return;
  _idempMap.set(key, { ts: Date.now(), res: resObj });
  if (_idempMap.size > 2000) {
    const now = Date.now();
    for (const [k, v] of _idempMap) { if (now - v.ts > 60000) _idempMap.delete(k); }
  }
}

app.get('/api/ranking', (req, res) => {
  res.json({ rankings: getRankings(), online: getOnlineSnapshot() });
});
app.get('/api/rankings', (req, res) => {
  res.json({ ok: true, rankings: getRankings(), online: getOnlineSnapshot() });
});
app.get('/api/chat', (req, res) => {
  res.json({ ok: true, chat: (db.chat || []).slice(-40), online: getOnlineSnapshot() });
});
app.post('/api/chat', (req, res) => {
  const b = req.body || {};
  const uid = String(b.uid || 'anon');
  if (!checkRateLimit(`chat:${uid}`, 500)) {
    return res.status(429).json({ ok: false, error: '잠시 후 다시 입력해 주세요.' });
  }
  const text = String(b.text || '').trim().slice(0, 80);
  if (!text) return res.status(400).json({ ok: false, error: '메시지를 입력해 주세요.' });
  const rawN = String(b.name || '').trim();
  const name = (!rawN || rawN === '초보 센터장' || rawN === '센터장') ? '채굴러' : rawN.slice(0, 12);
  const clean = { id: b.id || ('c_' + Date.now()), uid, name, text, ts: Date.now() };
  db.chat ||= [];
  db.chat.push(clean);
  if (db.chat.length > 80) db.chat.shift();
  saveDb();
  broadcast({ type: 'chat', msg: clean });
  res.json({ ok: true, msg: clean, chat: db.chat.slice(-40) });
});

const _arenaDeals = new Map();
function buildArenaPaths() {
  const metas = [
    { ticker: 'LMN', name: '루멘', year: '2021', event: '변동성 돌파' },
    { ticker: 'VGA', name: '베가', year: '2022', event: '유동성 랠리' },
    { ticker: 'ORB', name: '오르빗', year: '2024', event: '기관 수급 급등' }
  ];
  const hints = ['단기 이평선 돌파 신호', '거래량 급증 박스권', '변동성 확대 구간'];
  const paths = [0, 1, 2].map(() => {
    let m = (Math.random() - 0.5) * 2.2;
    const arr = [100];
    for (let i = 1; i <= 24; i++) {
      m = m * 0.82 + (Math.random() - 0.5) * 2.1;
      arr.push(Number((arr[i - 1] * (1 + (m + (Math.random() - 0.5) * 1.4) / 100)).toFixed(4)));
    }
    return arr;
  });
  return { paths, hints, metas, bars: 20 };
}
app.all('/api/arena', (req, res) => {
  if (req.method === 'GET') {
    return res.json({ ok: true, rankings: getRankings() });
  }
  const b = req.body || {};
  const uid = String(req.headers['x-guild-device'] || b.uid || 'anon');
  const action = String(b.action || '');
  if (action === 'prepare') {
    if (!checkRateLimit(`arena_prep:${uid}`, 400)) {
      return res.status(429).json({ ok: false, error: '잠시 후 다시 시도해 주세요.' });
    }
    const deal = buildArenaPaths();
    const id = 'duel_' + Date.now() + '_' + Math.random().toString(36).slice(2, 7);
    _arenaDeals.set(id, { ...deal, ts: Date.now() });
    if (_arenaDeals.size > 500) {
      const now = Date.now();
      for (const [k, v] of _arenaDeals) { if (now - v.ts > 600000) _arenaDeals.delete(k); }
    }
    const hiddenPaths = deal.paths.map(p => p.slice(0, 21));
    return res.json({ ok: true, id, hints: deal.hints, metas: deal.metas, bars: deal.bars, paths: hiddenPaths });
  }
  if (action === 'commit') {
    if (!checkRateLimit(`arena_commit:${uid}`, 450)) {
      return res.status(429).json({ ok: false, error: '이미 경기를 시작하고 있습니다.' });
    }
    const id = String(b.id || '');
    const deal = _arenaDeals.get(id) || buildArenaPaths();
    _arenaDeals.delete(id);
    const bot = deal.paths.map(p => Math.abs((p[24] || 100) / (p[20] || 100) - 1)).reduce((best, v, i, all) => v > all[best] ? i : best, 0);
    const botSide = (deal.paths[bot][24] || 100) >= (deal.paths[bot][20] || 100) ? 1 : -1;
    return res.json({ ok: true, id, ...deal, bot, botSide });
  }
  return res.status(400).json({ ok: false, error: 'unknown arena action' });
});

app.post('/api/player/sync', express.text({ type: 'text/plain', limit: '256kb' }), (req, res) => {
  let p = req.body;
  if (typeof p === 'string') { try { p = JSON.parse(p); } catch { p = null; } }
  if (!p || !p.uid) return res.status(400).json({ error: 'uid required' });
  const prev = db.players[p.uid] || {};
  const isClosing = !!p.offline;
  const rawName = String(p.name || prev.name || '').trim();
  const cleanName = (!rawName || rawName === '초보 센터장' || rawName === '초보채굴장' || rawName === '센터장')
    ? ('채굴러' + (100 + (Math.abs(String(p.uid).split('').reduce((a,c)=>((a<<5)-a)+c.charCodeAt(0),0)) % 900)))
    : rawName.slice(0, 12);
  db.players[p.uid] = {
    ...prev,
    ...p,
    name: cleanName,
    offline: undefined,
    wealth: Math.max(0, Number(p.wealth ?? prev.wealth ?? 0)),
    lastSeen: isClosing ? (Date.now() - 45000) : Date.now()
  };
  saveDb();
  res.json({ ok: true, rankings: getRankings(), online: getOnlineSnapshot(), chat: (db.chat || []).slice(-40) });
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


function formatPolyMarket(m, uid) {
  const yp = Math.max(1, Number(m.yesPool) || 1);
  const np = Math.max(1, Number(m.noPool) || 1);
  const total = yp + np;
  const yesProb = Math.round((yp / total) * 100);
  const noProb = 100 - yesProb;
  const yesMult = Math.max(1.05, Math.min(10, Number((total / yp).toFixed(2))));
  const noMult = Math.max(1.05, Math.min(10, Number((total / np).toFixed(2))));
  const myBet = uid && m.bets?.[uid] ? m.bets[uid] : null;
  return {
    id: m.id,
    tag: m.tag,
    question: m.question,
    deadline: m.deadline,
    status: m.status,
    outcome: m.outcome,
    yesPool: yp,
    noPool: np,
    totalPool: total,
    yesProb,
    noProb,
    yesMult,
    noMult,
    myBet
  };
}


function purgeTestCustomCoins() {
  db.customCoins ||= [];
  const before = db.customCoins.length;
  db.customCoins = db.customCoins.filter(c => !String(c?.name || '').includes('종현'));
  if (db.customCoins.length !== before) saveDb();
}

app.get('/api/core/coins', (req, res) => {
  purgeTestCustomCoins();
  res.json({ ok: true, coins: db.customCoins });
});

// ═══════════════════════════════════════════════════════════════
// REAL PLAYER-ONLY P2P CORE / USDT EXCHANGE (NO AI WHALES / BOTS)
// ═══════════════════════════════════════════════════════════════
function ensureCoreMarket() {
  if (!db.coreMarket || typeof db.coreMarket !== 'object') {
    db.coreMarket = { orders: [], trades: [], pendingPayouts: {}, lastPrice: 12 };
  }
  db.coreMarket.orders ||= [];
  db.coreMarket.trades ||= [];
  db.coreMarket.pendingPayouts ||= {};
  if (!Number.isFinite(db.coreMarket.lastPrice) || db.coreMarket.lastPrice <= 0) db.coreMarket.lastPrice = 12;
  // Clean any legacy bot/AI orders if ever present
  db.coreMarket.orders = db.coreMarket.orders.filter(o => o && o.remaining > 0 && !String(o.uid || '').startsWith('bot') && !String(o.id || '').startsWith('ai'));
  return db.coreMarket;
}

function buildCoreMarketSnapshot(uid = '') {
  const cm = ensureCoreMarket();
  const asks = cm.orders.filter(o => o.side === 'sell' && o.remaining > 0)
    .sort((a, b) => a.price - b.price || a.ts - b.ts);
  const bids = cm.orders.filter(o => o.side === 'buy' && o.remaining > 0)
    .sort((a, b) => b.price - a.price || a.ts - b.ts);
  const myOrders = uid ? cm.orders.filter(o => o.uid === uid && o.remaining > 0) : [];
  const pending = uid ? (cm.pendingPayouts[uid] || { usdt: 0, core: 0 }) : { usdt: 0, core: 0 };
  return {
    ok: true,
    lastPrice: cm.lastPrice,
    asks: asks.slice(0, 20),
    bids: bids.slice(0, 20),
    myOrders,
    trades: cm.trades.slice(0, 20),
    pending
  };
}

app.get('/api/core/market', (req, res) => {
  const uid = String(req.query.uid || '').trim();
  res.json(buildCoreMarketSnapshot(uid));
});

app.post('/api/core/market/claim', (req, res) => {
  const uid = String(req.body?.uid || '').trim();
  if (!uid) return res.status(400).json({ ok: false, error: 'invalid_uid' });
  const cm = ensureCoreMarket();
  const p = cm.pendingPayouts[uid] || { usdt: 0, core: 0 };
  const claimed = { usdt: Number(p.usdt || 0), core: Number(p.core || 0) };
  if (claimed.usdt > 0 || claimed.core > 0) {
    cm.pendingPayouts[uid] = { usdt: 0, core: 0 };
    saveDb();
  }
  res.json({ ...buildCoreMarketSnapshot(uid), claimed });
});

app.post('/api/core/market/order', (req, res) => {
  const b = req.body || {};
  const uid = String(b.uid || '').trim();
  const clientOrderId = String(b.clientOrderId || '').trim();
  if (clientOrderId) {
    const cached = getIdemp(`order:${uid}:${clientOrderId}`);
    if (cached) return res.json(cached);
  }
  if (uid && !checkRateLimit(`order:${uid}`, 450)) {
    return res.status(429).json({ ok: false, error: '주문이 너무 빠릅니다. 잠시 후 다시 시도해 주세요.' });
  }
  const rawOwner = String(b.name || '').trim();
  const ownerName = (!rawOwner || rawOwner === '초보 센터장' || rawOwner === '센터장') ? '채굴러' : rawOwner.slice(0, 12);
  const side = b.side === 'buy' ? 'buy' : 'sell';
  const price = Math.floor(Number(b.price) || 0);
  const qty = Math.floor(Number(b.qty) || 0);
  if (!uid || price < 1 || price > 100000000 || qty < 1 || qty > 100000) {
    return res.status(400).json({ ok: false, error: '가격(1 이상 정수)과 수량(1 CORE 이상)을 확인해 주세요.' });
  }
  const cm = ensureCoreMarket();
  let remaining = qty;
  let filledQty = 0;
  let filledUsdt = 0;
  const now = Date.now();

  // Match against opposite real-player orders (price-time priority, no self-trade)
  const candidates = cm.orders
    .filter(o => o.side !== side && o.remaining > 0 && o.uid !== uid && (side === 'buy' ? o.price <= price : o.price >= price))
    .sort((a, c) => side === 'buy' ? (a.price - c.price || a.ts - c.ts) : (c.price - a.price || a.ts - c.ts));

  for (const opp of candidates) {
    if (remaining <= 0) break;
    const matchQty = Math.min(remaining, opp.remaining);
    const tradePrice = opp.price;
    const tradeUsdt = matchQty * tradePrice;
    remaining -= matchQty;
    opp.remaining -= matchQty;
    filledQty += matchQty;
    filledUsdt += tradeUsdt;
    cm.lastPrice = tradePrice;

    // Credit counterparty pending payout
    cm.pendingPayouts[opp.uid] ||= { usdt: 0, core: 0 };
    if (opp.side === 'sell') {
      cm.pendingPayouts[opp.uid].usdt += tradeUsdt;
    } else {
      cm.pendingPayouts[opp.uid].core += matchQty;
    }

    cm.trades.unshift({
      id: 'tr_' + now + '_' + Math.random().toString(36).slice(2, 6),
      price: tradePrice,
      qty: matchQty,
      side,
      buyer: side === 'buy' ? ownerName : opp.ownerName,
      seller: side === 'sell' ? ownerName : opp.ownerName,
      ts: now
    });
  }
  if (cm.trades.length > 40) cm.trades = cm.trades.slice(0, 40);
  cm.orders = cm.orders.filter(o => o.remaining > 0);

  let createdOrder = null;
  if (remaining > 0) {
    createdOrder = {
      id: 'ord_' + now + '_' + Math.random().toString(36).slice(2, 6),
      uid,
      ownerName,
      side,
      price,
      qty,
      remaining,
      ts: now
    };
    cm.orders.push(createdOrder);
  }
  saveDb();

  // If buyer paid limit price * qty upfront, calculate price-improvement USDT refund
  const usdtRefund = side === 'buy' ? Math.max(0, (filledQty * price) - filledUsdt) : 0;
  const orderResp = {
    ...buildCoreMarketSnapshot(uid),
    filledQty,
    filledUsdt,
    usdtRefund,
    remaining,
    order: createdOrder
  };
  if (clientOrderId) setIdemp(`order:${uid}:${clientOrderId}`, orderResp);
  res.json(orderResp);
});

app.post('/api/core/market/cancel', (req, res) => {
  const uid = String(req.body?.uid || '').trim();
  const oid = String(req.body?.oid || '').trim();
  if (uid && oid && !checkRateLimit(`cancel:${uid}:${oid}`, 400)) {
    return res.status(429).json({ ok: false, error: '취소 요청 처리 중입니다.' });
  }
  const cm = ensureCoreMarket();
  const idx = cm.orders.findIndex(o => o.id === oid && o.uid === uid);
  if (idx < 0) return res.status(404).json({ ok: false, error: '주문을 찾을 수 없거나 이미 체결되었습니다.' });
  const [removed] = cm.orders.splice(idx, 1);
  saveDb();
  res.json({
    ...buildCoreMarketSnapshot(uid),
    refund: {
      side: removed.side,
      core: removed.side === 'sell' ? removed.remaining : 0,
      usdt: removed.side === 'buy' ? removed.remaining * removed.price : 0
    }
  });
});

app.post('/api/core/mint-coin', (req, res) => {
  const reqUid = String(req.body?.uid || 'anon');
  const mintIdemp = String(req.body?.clientOrderId || '').trim();
  if (mintIdemp) {
    const cached = getIdemp(`mint:${reqUid}:${mintIdemp}`);
    if (cached) return res.json(cached);
  }
  if (!checkRateLimit(`mint:${reqUid}`, 1000)) {
    return res.status(429).json({ ok: false, error: '코인 발행 요청이 처리 중입니다.' });
  }
  db.customCoins ||= [];
  if (db.customCoins.length >= 10) {
    return res.status(400).json({ ok: false, error: '서버 발행 한도(최대 10종)가 모두 찼습니다!' });
  }
  const { uid, ownerName, name, ticker, symbol } = req.body || {};
  const cleanName = String(name || '').trim().slice(0, 8);
  const cleanTicker = String(ticker || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 5);
  const cleanSym = String(symbol || '🪙').trim().slice(0, 4) || '🪙';
  if (!/^[가-힣a-zA-Z0-9 ]{2,8}$/.test(cleanName) || cleanTicker.length < 2) {
    return res.status(400).json({ ok: false, error: '코인 이름은 한글/영문 2~8자, 티커는 영문 2~5자로 입력해 주세요.' });
  }
  if (db.customCoins.some(c => c.ticker === cleanTicker)) {
    return res.status(400).json({ ok: false, error: '이미 서버에 등록된 티커입니다!' });
  }
  const entry = {
    id: 'cc_' + (db.customCoins.length + 1),
    uid: String(uid || 'anon'),
    ownerName: String(ownerName || '센터장').slice(0, 12),
    name: cleanName,
    ticker: cleanTicker,
    symbol: cleanSym,
    ts: Date.now()
  };
  db.customCoins.push(entry);
  saveDb();
  const mintResp = { ok: true, coin: entry, coins: db.customCoins };
  if (mintIdemp) setIdemp(`mint:${reqUid}:${mintIdemp}`, mintResp);
  res.json(mintResp);
});

app.get('/api/poly', (req, res) => {
  db.polymarket ||= freshPolymarket();
  const uid = String(req.query.uid || '');
  res.json({ ok: true, markets: db.polymarket.markets.map(m => formatPolyMarket(m, uid)) });
});

app.post('/api/poly/bet', (req, res) => {
  db.polymarket ||= freshPolymarket();
  const { uid, marketId, side, amount, clientOrderId } = req.body || {};
  if (clientOrderId) {
    const cached = getIdemp(`poly:${uid}:${clientOrderId}`);
    if (cached) return res.json(cached);
  }
  if (uid && !checkRateLimit(`poly:${uid}`, 450)) {
    return res.status(429).json({ ok: false, error: '베팅 요청이 너무 빠릅니다.' });
  }
  const m = db.polymarket.markets.find(x => x.id === marketId);
  const amt = Math.max(1, Math.min(1000, Math.floor(Number(amount) || 0)));
  if (!uid || !m || m.status !== 'open' || (side !== 'yes' && side !== 'no') || amt < 1) {
    return res.status(400).json({ ok: false, error: '유효하지 않은 배팅 요청입니다.' });
  }
  m.bets ||= {};
  const prev = m.bets[uid];
  if (prev && prev.side !== side) {
    return res.status(400).json({ ok: false, error: '이미 반대 포지션에 배팅하셨습니다.' });
  }
  if (side === 'yes') m.yesPool = (Number(m.yesPool) || 0) + amt;
  else m.noPool = (Number(m.noPool) || 0) + amt;
  m.bets[uid] = { side, amount: (prev?.amount || 0) + amt, claimed: false };
  saveDb();
  const polyResp = { ok: true, markets: db.polymarket.markets.map(x => formatPolyMarket(x, uid)) };
  if (clientOrderId) setIdemp(`poly:${uid}:${clientOrderId}`, polyResp);
  res.json(polyResp);
});

app.post('/api/poly/claim', (req, res) => {
  db.polymarket ||= freshPolymarket();
  const { uid, marketId } = req.body || {};
  const m = db.polymarket.markets.find(x => x.id === marketId);
  if (!uid || !m || m.status !== 'resolved') {
    return res.status(400).json({ ok: false, error: '아직 정산되지 않은 시장입니다.' });
  }
  const bet = m.bets?.[uid];
  if (!bet || bet.claimed) {
    return res.status(400).json({ ok: false, error: '수령할 보상이 없습니다.' });
  }
  bet.claimed = true;
  let rewardPoly = 0;
  if (bet.side === m.outcome) {
    const info = formatPolyMarket(m, uid);
    const mult = m.outcome === 'yes' ? info.yesMult : info.noMult;
    rewardPoly = Math.max(bet.amount + 1, Math.round(bet.amount * mult));
  }
  saveDb();
  res.json({ ok: true, won: bet.side === m.outcome, rewardPoly, markets: db.polymarket.markets.map(x => formatPolyMarket(x, uid)) });
});

app.post('/api/poly/admin/create', (req, res) => {
  db.polymarket ||= freshPolymarket();
  const { adminKey, tag, question, deadline, seedYes, seedNo } = req.body || {};
  if (String(adminKey || '') !== ADMIN_KEY) {
    return res.status(403).json({ ok: false, error: '운영자 인증키가 올바르지 않습니다.' });
  }
  if (!question || !deadline) {
    return res.status(400).json({ ok: false, error: '질문과 마감 기한을 입력해 주세요.' });
  }
  const id = 'pm_' + Date.now();
  db.polymarket.markets.unshift({
    id,
    tag: String(tag || '현실 이슈').slice(0, 14),
    question: String(question).slice(0, 100),
    deadline: String(deadline).slice(0, 30),
    status: 'open',
    outcome: null,
    yesPool: Math.max(5, Math.floor(Number(seedYes) || 10)),
    noPool: Math.max(5, Math.floor(Number(seedNo) || 10)),
    bets: {}
  });
  saveDb();
  res.json({ ok: true, markets: db.polymarket.markets.map(x => formatPolyMarket(x, '')) });
});

app.post('/api/poly/admin/resolve', (req, res) => {
  db.polymarket ||= freshPolymarket();
  const { adminKey, marketId, outcome } = req.body || {};
  if (String(adminKey || '') !== ADMIN_KEY) {
    return res.status(403).json({ ok: false, error: '운영자 인증키가 올바르지 않습니다.' });
  }
  const m = db.polymarket.markets.find(x => x.id === marketId);
  if (!m || (outcome !== 'yes' && outcome !== 'no')) {
    return res.status(400).json({ ok: false, error: '시장 또는 결과 값이 잘못되었습니다.' });
  }
  m.status = 'resolved';
  m.outcome = outcome;
  saveDb();
  res.json({ ok: true, markets: db.polymarket.markets.map(x => formatPolyMarket(x, '')) });
});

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
    const prevP = db.players[acct.uid] || {};
    db.players[acct.uid] = {
      ...prevP,
      uid: acct.uid,
      name: saveData.nickname || prevP.name || acct.username,
      wealth: Math.max(Number(prevP.wealth || 0), Math.floor(Number(saveData.usd || 0))),
      hash: Math.max(Number(prevP.hash || 0), Math.floor(Number(saveData._lastHash || 0))),
      arenaRating: Number(saveData.arena?.rating ?? prevP.arenaRating ?? 1000),
      defenseStage: Number(saveData.defenseStage ?? prevP.defenseStage ?? ((saveData.eraIndex || 0) * 2)) || 0,
      eraIndex: saveData.eraIndex ?? prevP.eraIndex ?? 0,
      titleId: saveData.equippedTitle || prevP.titleId || 'genesis',
      lastSeen: Date.now()
    };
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

app.post('/api/auth/delete', (req, res) => {
  const token = String(req.body?.token || req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  const password = String(req.body?.password || '');
  const decoded = verifyToken(token);
  if (!decoded) return res.status(401).json({ error: '로그인이 만료되었습니다. 다시 로그인해 주세요.' });
  const acct = (db.accounts || {})[decoded.u];
  if (!acct) return res.status(404).json({ error: '계정을 찾을 수 없습니다.' });
  if (!verifyPassword(password, acct.salt, acct.hash)) {
    return res.status(401).json({ error: '비밀번호가 올바르지 않습니다.' });
  }
  const uid = acct.uid;
  delete db.accounts[decoded.u];
  if (uid && db.players && db.players[uid]) delete db.players[uid];
  if (uid && db.guildState && Array.isArray(db.guildState.guilds)) {
    for (const g of db.guildState.guilds) {
      if (Array.isArray(g.members)) g.members = g.members.filter(m => m && m.uid !== uid);
    }
  }
  saveDb();
  res.json({ ok: true, deleted: true });
});


// ═══════════════════════════════════════════════════════════════
// GLOBAL AUTHORITATIVE MAINNET LEDGER (Single Shared Total Mined)
// ═══════════════════════════════════════════════════════════════
const MAINNET_CAP_MILLI = 21000000000; // 21,000,000 CORE in milli-units
const MAINNET_BLOCK_MS = 600000;       // 10 minutes per block
function mainnetBlockRewardMilli(minted) {
  return minted < 10500000000 ? 10000 : minted < 15750000000 ? 5000 : minted < 18375000000 ? 2500 : 1250;
}
function ensureGlobalMainnet() {
  const now = Date.now();
  if (!db.mainnet || typeof db.mainnet !== 'object') {
    db.mainnet = {
      genesisAt: now,
      at: now,
      blocks: 0,
      minted: 0,
      burned: 0,
      miners: {},
      pendingCore: {}
    };
  }
  db.mainnet.miners ||= {};
  db.mainnet.pendingCore ||= {};
  return db.mainnet;
}
function advanceGlobalMainnet() {
  const mn = ensureGlobalMainnet();
  const now = Date.now();
  let steps = 0;
  let changed = false;
  while (mn.at + MAINNET_BLOCK_MS <= now && steps++ < 576) {
    mn.at += MAINNET_BLOCK_MS;
    mn.blocks += 1;
    const reward = Math.min(MAINNET_CAP_MILLI - mn.minted, mainnetBlockRewardMilli(mn.minted));
    const active = Object.entries(mn.miners).filter(([, m]) => (m.hash || 0) > 0 && (now - (m.lastSeen || 0)) < 7 * 86400 * 1000);
    const totalH = active.reduce((a, [, m]) => a + (m.hash || 0), 0);
    if (reward > 0) {
      mn.minted += reward;
      if (totalH > 0) {
        for (const [u, m] of active) {
          const share = Math.floor(reward * (m.hash / totalH));
          if (share > 0) mn.pendingCore[u] = (mn.pendingCore[u] || 0) + share;
        }
      }
    }
    changed = true;
  }
  if (changed) saveDb();
  return mn;
}

app.post('/api/mainnet/sync', (req, res) => {
  const mn = advanceGlobalMainnet();
  const body = req.body || {};
  const uid = String(body.uid || '').trim();
  const name = String(body.name || '센터장').trim().slice(0, 12);
  const hash = Math.max(0, Math.floor(Number(body.hash) || 0));
  let claimedMilli = 0;
  if (uid && uid !== 'anon') {
    mn.miners[uid] = { name, hash, lastSeen: Date.now() };
    if ((mn.pendingCore[uid] || 0) > 0) {
      claimedMilli = mn.pendingCore[uid];
      mn.pendingCore[uid] = 0;
    }
    saveDb();
  }
  const now = Date.now();
  const peers = Object.entries(mn.miners)
    .filter(([, m]) => (m.hash || 0) > 0 && (now - (m.lastSeen || 0)) < 7 * 86400 * 1000)
    .map(([u, m]) => ({ uid: u, name: m.name || '센터장', hash: m.hash || 0 }))
    .sort((a, b) => b.hash - a.hash);
  const totalHash = peers.reduce((a, p) => a + p.hash, 0);
  res.json({
    ok: true,
    blocks: mn.blocks,
    minted: mn.minted,
    burned: mn.burned || 0,
    at: mn.at,
    totalHash,
    topPeers: peers.slice(0, 5),
    claimedMilli
  });
});


// ═══════════════════════════════════════════════════════════════
// EVENT RAFFLE, VIRAL INVITE & GUILD-ONLY CHAT APIS
// ═══════════════════════════════════════════════════════════════
app.post('/api/event/raffle', (req, res) => {
  const b = req.body || {};
  const uid = String(b.uid || '').trim();
  const name = String(b.name || '센터장').trim().slice(0, 14);
  const prizeId = String(b.prizeId || '').trim();
  const count = Math.max(1, Math.min(100, Math.floor(Number(b.count) || 1)));
  if (!uid || !prizeId) return res.status(400).json({ error: 'invalid_params' });
  db.raffle ||= { entries: [], totals: {} };
  db.raffle.entries.push({ id: 'rf_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6), uid, name, prizeId, count, ts: Date.now() });
  if (db.raffle.entries.length > 5000) db.raffle.entries = db.raffle.entries.slice(-5000);
  db.raffle.totals[prizeId] = (db.raffle.totals[prizeId] || 0) + count;
  saveDb();
  res.json({ ok: true, prizeTotal: db.raffle.totals[prizeId], totals: db.raffle.totals });
});

app.get('/api/event/raffle/summary', (req, res) => {
  db.raffle ||= { entries: [], totals: {} };
  res.json({ ok: true, totals: db.raffle.totals, totalCount: db.raffle.entries.length });
});

app.post('/api/invite/register', (req, res) => {
  const b = req.body || {};
  const uid = String(b.uid || '').trim();
  const code = String(b.code || '').trim().toUpperCase();
  if (!uid || !/^CC-[A-Z0-9]{6}$/.test(code)) return res.status(400).json({ error: 'invalid_code' });
  db.invites ||= { codeToUid: {}, uidToCode: {}, redeemedBy: {}, invitedCount: {}, pendingInviterRewards: {} };
  if (!db.invites.codeToUid[code]) db.invites.codeToUid[code] = uid;
  db.invites.uidToCode[uid] = code;
  const pending = Number(db.invites.pendingInviterRewards[uid] || 0);
  if (pending > 0) db.invites.pendingInviterRewards[uid] = 0;
  saveDb();
  res.json({ ok: true, invitedCount: Number(db.invites.invitedCount[uid] || 0), claimedInviterRewards: pending });
});

app.post('/api/invite/redeem', (req, res) => {
  const b = req.body || {};
  const uid = String(b.uid || '').trim();
  const code = String(b.code || '').trim().toUpperCase();
  if (!uid || !/^CC-[A-Z0-9]{6}$/.test(code)) return res.status(400).json({ ok: false, error: '올바른 코드 형식이 아닙니다.' });
  db.invites ||= { codeToUid: {}, uidToCode: {}, redeemedBy: {}, invitedCount: {}, pendingInviterRewards: {} };
  if (db.invites.redeemedBy[uid]) return res.status(400).json({ ok: false, error: '이미 초대 코드를 등록한 계정입니다.' });
  const ownerUid = db.invites.codeToUid[code];
  if (!ownerUid) return res.status(404).json({ ok: false, error: '존재하지 않는 초대 코드입니다.' });
  if (ownerUid === uid) return res.status(400).json({ ok: false, error: '본인의 초대 코드는 입력할 수 없습니다.' });
  db.invites.redeemedBy[uid] = code;
  db.invites.invitedCount[ownerUid] = (db.invites.invitedCount[ownerUid] || 0) + 1;
  db.invites.pendingInviterRewards[ownerUid] = (db.invites.pendingInviterRewards[ownerUid] || 0) + 1;
  saveDb();
  res.json({ ok: true, code, rewardGems: 500, rewardCore: 5 });
});

app.get('/api/guild/chat', (req, res) => {
  const gid = Number(req.query.gid || 0);
  if (!gid) return res.json({ ok: true, messages: [] });
  db.guildChats ||= {};
  res.json({ ok: true, messages: (db.guildChats[gid] || []).slice(-50) });
});

app.post('/api/guild/chat', (req, res) => {
  const b = req.body || {};
  const gid = Number(b.gid || 0);
  const uid = String(b.uid || '').trim();
  const name = String(b.name || '길드원').trim().slice(0, 12);
  const role = String(b.role || 'member');
  const text = String(b.text || '').trim().slice(0, 100);
  const gs = db.guildState;
  if (!gid || !uid || !text) return res.status(400).json({ error: 'invalid_params' });
  if (!gs || gs.memberships?.[uid] !== gid) return res.status(403).json({ error: 'not_guild_member' });
  db.guildChats ||= {};
  const list = (db.guildChats[gid] ||= []);
  const msg = { id: 'gc_' + Date.now() + '_' + Math.random().toString(36).slice(2, 5), uid, name, role, text, ts: Date.now() };
  list.push(msg);
  if (list.length > 60) db.guildChats[gid] = list.slice(-60);
  saveDb();
  try { broadcast({ type: 'guild_chat', gid, msg }); } catch {}
  res.json({ ok: true, msg, messages: db.guildChats[gid].slice(-50) });
});

app.all('/api/war', handleGuildApi);

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false });
server.on('upgrade', (req, socket, head) => {
  const pathname = String(req.url || '').split('?')[0];
  if (pathname === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req);
    });
  } else {
    socket.destroy();
  }
});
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

    if (data.type === 'hello' && data.uid) {
      ws.uid = String(data.uid);
      if (db.players[ws.uid]) db.players[ws.uid].lastSeen = Date.now();
      broadcast({ type: 'presence', online: getOnlineSnapshot(), rankings: getRankings() });
    }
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


function migrateTestNicknamesOnce() {
  db.meta ||= {};
  if (db.meta.testNicksMigrated) return;
  const pool = [
    '비트코인존버', '도지화성행', '사토시제자', '새벽차트러', '이더리움킹',
    '풀매수장인', '청산은없다', '반감기헌터', '채굴장사장', '해시폭격기',
    '알트불장러', '김프사냥꾼', '솔라나질주', '리플가즈아', '코린이탈출',
    '네온채굴단', '블록검증관', '고래추적자', '떡상가보즈아', '존버는승리',
    '차트읽는곰', '불장마스터', '코인연금술', '야간채굴러', '한강뷰가자',
    '현물외길', '저점매수왕', '익절타이밍', '메인넷개척', '시드복사기',
    '비트맥시', '채굴기풀가동', '전기세폭탄', '냉각수장인', '도지아빠',
    '이더수집가', '선물고수', '아레나챔프', '폴리예언가', '코어수확자',
    '업비트단타', '새벽물타기', '장투의신', '해시매니아', '크립토헌터'
  ];
  // Shuffle pool once
  for (let i = pool.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [pool[i], pool[j]] = [pool[j], pool[i]];
  }
  const usedNames = new Set(Object.values(db.players || {}).map(p => String(p?.name || '').trim()));
  let poolIdx = 0;
  let changed = 0;
  const isDefaultTestNick = (n) => {
    const s = String(n || '').replace(/\s+/g, '').trim();
    return !s || s === '초보센터장' || s === '초보채굴장' || s === '센터장';
  };
  for (const [uid, p] of Object.entries(db.players || {})) {
    if (!p || !isDefaultTestNick(p.name)) continue;
    let pick = '';
    while (poolIdx < pool.length) {
      const cand = pool[poolIdx++];
      if (!usedNames.has(cand)) { pick = cand; break; }
    }
    if (!pick) pick = '채굴러' + String(100 + changed);
    usedNames.add(pick);
    p.name = pick;
    if (db.guildState?.memberNames && db.guildState.memberNames[uid]) {
      db.guildState.memberNames[uid] = pick;
    }
    if (db.mainnet?.miners && db.mainnet.miners[uid]) {
      db.mainnet.miners[uid].name = pick;
    }
    changed++;
  }
  db.meta.testNicksMigrated = true;
  saveDb();
  if (changed > 0) console.log(`[One-Time Launch Prep] Renamed ${changed} test accounts to crypto nicknames.`);
}

initPersistence().then(() => {
  sanitizeLegacyAiGuilds();
  sanitizeLegacyPlayers();
  backfillPlayersFromAccounts();
  migrateTestNicknamesOnce();
  (function migrateDefaultNicksToMinerNum() {
    let changed = 0;
    const isDef = (n) => {
      const s = String(n || '').replace(/\s+/g, '').trim();
      return !s || s === '초보센터장' || s === '초보채굴장' || s === '센터장';
    };
    const used = new Set(Object.values(db.players || {}).map(p => String(p?.name || '').trim()));
    for (const [uid, p] of Object.entries(db.players || {})) {
      if (!p || !isDef(p.name)) continue;
      let pick = '';
      for (let k = 0; k < 50; k++) {
        const cand = '채굴러' + (100 + Math.floor(Math.random() * 900));
        if (!used.has(cand)) { pick = cand; break; }
      }
      if (!pick) pick = '채굴러' + (1000 + changed);
      used.add(pick);
      p.name = pick;
      if (db.guildState?.memberNames?.[uid]) db.guildState.memberNames[uid] = pick;
      if (db.mainnet?.miners?.[uid]) db.mainnet.miners[uid].name = pick;
      changed++;
    }
    if (changed > 0) { saveDb(); console.log(`[Nick Migration] Converted ${changed} default nicknames to 채굴러XXX.`); }
  })();
  setInterval(() => { flushDb().catch(() => {}); }, 30000);
  server.listen(PORT, () => {
    console.log(`Crypto Core Tycoon Server running on port ${PORT} | storage=${getStorageMode()} | dataDir=${DATA_DIR} | players=${Object.keys(db.players).length} | accounts=${Object.keys(db.accounts).length}`);
  });
});
for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    try { await flushDb(); } catch {}
    process.exit(0);
  });
}
