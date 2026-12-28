const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);
const io = new Server(server);
const N = 15;

// 저장소: DATABASE_URL이 있으면 Postgres(영구), 없으면 data.json(임시)
let pool = null;
const FILE = path.join(__dirname, 'data.json');
let data = { users: {}, games: [] };

async function initStore() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require('pg');
    pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
    pool.on('error', e => console.error(e.message));
    await pool.query('CREATE TABLE IF NOT EXISTS users(id text PRIMARY KEY, token text)');
    await pool.query('CREATE TABLE IF NOT EXISTS games(n serial PRIMARY KEY, rec jsonb)');
  } else {
    try { data = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch {}
  }
}
const saveFile = () => fs.writeFile(FILE, JSON.stringify(data), () => {});

// ID는 처음 만든 브라우저(token)만 다시 쓸 수 있음
async function claimId(id, token) {
  if (pool) {
    await pool.query('INSERT INTO users VALUES($1,$2) ON CONFLICT DO NOTHING', [id, token]);
    const r = await pool.query('SELECT token FROM users WHERE id=$1', [id]);
    return r.rows[0].token === token;
  }
  const key = '$' + id;
  if (!data.users[key]) { data.users[key] = token; saveFile(); }
  return data.users[key] === token;
}
async function addGame(rec) {
  rec.at = Date.now();
  try {
    if (pool) await pool.query('INSERT INTO games(rec) VALUES($1)', [JSON.stringify(rec)]);
    else { data.games.push(rec); data.games = data.games.slice(-2000); saveFile(); }
  } catch (e) { console.error('저장 실패', e.message); }
}
async function gamesOf(id) {
  if (pool) {
    const r = await pool.query("SELECT rec FROM games WHERE rec->>'black'=$1 OR rec->>'white'=$1 ORDER BY n DESC LIMIT 50", [id]);
    return r.rows.map(x => x.rec);
  }
  return data.games.filter(g => g.black === id || g.white === id).slice(-50).reverse();
}

const online = new Map(); // id -> socket

function broadcastUsers() {
  io.emit('users', [...online].map(([id, s]) => ({ id, busy: !!s.data.room })));
}
function isWin(b, x, y, c) {
  return [[1,0],[0,1],[1,1],[1,-1]].some(([dx, dy]) => {
    let n = 1;
    for (const d of [1, -1])
      for (let i = 1; b[y + dy*i*d]?.[x + dx*i*d] === c; i++) n++;
    return n >= 5;
  });
}
async function endGame(room, winner, reason) {
  if (room.over) return;
  room.over = true;
  for (const p of room.players) p.data.room = null;
  const [black, white] = room.players.map(p => p.data.id);
  await addGame({ black, white, winner: winner ? [black, white][winner - 1] : null, moves: room.moves, mode: 'pvp' });
  for (const p of room.players) p.emit('over', { winner, reason });
  broadcastUsers();
}

io.on('connection', socket => {
  const on = (ev, fn) => socket.on(ev, async (...a) => {
    try { await fn(...a); } catch (e) { console.error(ev, e.message); }
  });

  on('login', async ({ id, token }, cb) => {
    id = String(id || '').trim();
    if (!/^[가-힣a-zA-Z0-9_]{2,12}$/.test(id)) return cb({ error: 'ID는 한글·영문·숫자 2~12자로 정해 주세요.' });
    if (socket.data.id) return cb({ error: '이미 접속했어요.' });
    if (!await claimId(id, String(token))) return cb({ error: '다른 사람이 쓰는 ID예요. 다른 ID를 정해 주세요.' });
    if (online.has(id)) return cb({ error: '이 ID는 지금 접속 중이에요.' });
    socket.data.id = id;
    online.set(id, socket);
    cb({ id });
    broadcastUsers();
  });

  on('challenge', (to) => {
    const t = online.get(to);
    if (!socket.data.id || !t || t === socket) return;
    if (socket.data.room || t.data.room) return socket.emit('notice', '지금은 신청할 수 없어요. 대국 중이에요.');
    socket.data.asked = to;
    t.emit('challenged', socket.data.id);
    socket.emit('notice', to + '님에게 신청했어요.');
  });

  on('answer', ({ from, ok }) => {
    const other = online.get(from);
    if (!other || other.data.asked !== socket.data.id) return socket.emit('notice', '만료된 신청이에요.');
    other.data.asked = null;
    if (!ok) return other.emit('notice', socket.data.id + '님이 거절했어요.');
    if (socket.data.room || other.data.room) return socket.emit('notice', '이미 대국 중이에요.');
    const players = Math.random() < 0.5 ? [socket, other] : [other, socket];
    const room = { players, board: Array.from({ length: N }, () => Array(N).fill(0)), turn: 1, moves: [], over: false };
    players.forEach((p, i) => {
      p.data.room = room;
      p.emit('start', { color: i + 1, black: players[0].data.id, white: players[1].data.id });
    });
    broadcastUsers();
  });

  on('move', async ({ x, y }) => {
    const r = socket.data.room;
    if (!r || r.over || r.players[r.turn - 1] !== socket) return;
    if (!Number.isInteger(x) || !Number.isInteger(y) || r.board[y]?.[x] !== 0) return;
    const c = r.turn;
    r.board[y][x] = c;
    r.moves.push([x, y]);
    r.turn = 3 - c;
    for (const p of r.players) p.emit('moved', { x, y, c });
    if (isWin(r.board, x, y, c)) await endGame(r, c, 'five');
    else if (r.moves.length === N * N) await endGame(r, 0, 'draw');
  });

  const forfeit = async () => {
    const r = socket.data.room;
    if (r) await endGame(r, 2 - r.players.indexOf(socket), 'resign');
  };
  on('resign', forfeit);
  on('aiResult', async ({ result, moves }) => {
    const id = socket.data.id;
    if (!id || !Array.isArray(moves) || moves.length > N * N) return;
    const winner = result === 'win' ? id : result === 'lose' ? 'AI' : null;
    await addGame({ black: id, white: 'AI', winner, moves, mode: 'ai' });
  });
  on('history', async cb => { if (socket.data.id) cb(await gamesOf(socket.data.id)); });
  on('disconnect', async () => {
    await forfeit();
    if (online.get(socket.data.id) === socket) online.delete(socket.data.id);
    broadcastUsers();
  });
});

initStore()
  .then(() => server.listen(process.env.PORT || 3000, () => console.log('omok on')))
  .catch(e => { console.error(e); process.exit(1); });
