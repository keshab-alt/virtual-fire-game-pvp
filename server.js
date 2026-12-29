const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const PUBLIC_DIR = fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : __dirname;
const MAX_HP = 200;
const ROUND_SECONDS = 90;

const rooms = new Map();
const socketMeta = new WeakMap();

const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function makeCode() {
  for (let i = 0; i < 40; i++) {
    let code = '';
    for (let j = 0; j < 4; j++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!rooms.has(code)) return code;
  }
  return String(Math.floor(1000 + Math.random() * 9000));
}

function send(ws, msg) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

function broadcast(room, msg) {
  for (const p of room.players) {
    if (p && p.ws) send(p.ws, msg);
  }
}

function snapshot(room) {
  return {
    code: room.code,
    phase: room.phase,
    maxHp: MAX_HP,
    timeLeft: room.timeLeft,
    winner: room.winner,
    players: room.players.map((p) =>
      p
        ? {
            id: p.id,
            name: p.name,
            color: p.color,
            hp: p.hp,
            kills: p.kills,
            shieldActive: p.shieldActive,
            connected: Boolean(p.ws && p.ws.readyState === WebSocket.OPEN),
            rematchReady: p.rematchReady,
          }
        : null
    ),
  };
}

function stopTimer(room) {
  if (room.timer) {
    clearInterval(room.timer);
    room.timer = null;
  }
}

function finishRound(room, winnerIndex) {
  stopTimer(room);
  room.phase = 'ended';
  room.winner = winnerIndex;
  if (winnerIndex === 0 || winnerIndex === 1) {
    room.players[winnerIndex].kills += 1;
  }
  broadcast(room, { type: 'state', room: snapshot(room) });
}

function startRound(room) {
  stopTimer(room);
  room.phase = 'playing';
  room.timeLeft = ROUND_SECONDS;
  room.winner = null;
  room.lastTickAt = Date.now();

  for (const p of room.players) {
    if (p) {
      p.hp = MAX_HP;
      p.shieldActive = false;
      p.shieldUntil = 0;
      p.lastHitAt = 0;
      p.rematchReady = false;
    }
  }

  broadcast(room, { type: 'state', room: snapshot(room) });

  room.timer = setInterval(() => {
    if (room.phase !== 'playing') return;
    const now = Date.now();
    // Expire active shields
    for (const p of room.players) {
      if (p && p.shieldActive && now >= p.shieldUntil) {
        p.shieldActive = false;
        broadcast(room, { type: 'state', room: snapshot(room) });
      }
    }

    if (now - room.lastTickAt >= 1000) {
      room.lastTickAt = now;
      room.timeLeft = Math.max(0, room.timeLeft - 1);
      broadcast(room, { type: 'tick', timeLeft: room.timeLeft });
      if (room.timeLeft <= 0) {
        const [p0, p1] = room.players;
        const winner =
          !p0 || !p1 ? null : p0.hp === p1.hp ? 'draw' : p0.hp > p1.hp ? 0 : 1;
        finishRound(room, winner);
      }
    }
  }, 150);
}

function leaveRoom(ws) {
  const meta = socketMeta.get(ws);
  if (!meta) return;
  const room = rooms.get(meta.code);
  if (room) {
    const p = room.players[meta.index];
    if (p && p.ws === ws) p.ws = null;
    if (room.players.every((pl) => !pl || !pl.ws)) {
      stopTimer(room);
      rooms.delete(meta.code);
    } else {
      broadcast(room, { type: 'state', room: snapshot(room) });
    }
  }
  socketMeta.delete(ws);
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
};

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  let filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
  if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
    filePath = path.join(PUBLIC_DIR, 'index.html');
  }
  const ext = path.extname(filePath).toLowerCase();
  res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
  fs.createReadStream(filePath).pipe(res);
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === 'ping') {
      send(ws, { type: 'pong', t: msg.t, s: Date.now() });
      return;
    }

    if (msg.type === 'create') {
      leaveRoom(ws);
      const code = makeCode();
      const room = {
        code,
        phase: 'waiting',
        timeLeft: ROUND_SECONDS,
        winner: null,
        timer: null,
        lastTickAt: 0,
        players: [
          {
            id: 0,
            name: String(msg.name || 'Player 1').trim().slice(0, 16) || 'Player 1',
            color: /^#[0-9a-fA-F]{6}$/.test(msg.color) ? msg.color : '#2dd4ea',
            hp: MAX_HP,
            kills: 0,
            shieldActive: false,
            shieldUntil: 0,
            lastHitAt: 0,
            rematchReady: false,
            ws,
          },
          null,
        ],
      };
      rooms.set(code, room);
      socketMeta.set(ws, { code, index: 0 });
      send(ws, { type: 'joined', index: 0, room: snapshot(room) });
      return;
    }

    if (msg.type === 'join') {
      const code = String(msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: `Room "${code}" not found.` });
        return;
      }
      if (room.players[1] && room.players[1].ws) {
        send(ws, { type: 'error', message: `Room "${code}" is full.` });
        return;
      }
      leaveRoom(ws);
      const p0Color = room.players[0].color.toLowerCase();
      let color = /^#[0-9a-fA-F]{6}$/.test(msg.color) ? msg.color : '#ff4d6d';
      if (color.toLowerCase() === p0Color) color = '#ff4d6d';

      room.players[1] = {
        id: 1,
        name: String(msg.name || 'Player 2').trim().slice(0, 16) || 'Player 2',
        color,
        hp: MAX_HP,
        kills: 0,
        shieldActive: false,
        shieldUntil: 0,
        lastHitAt: 0,
        rematchReady: false,
        ws,
      };
      socketMeta.set(ws, { code, index: 1 });
      send(ws, { type: 'joined', index: 1, room: snapshot(room) });
      startRound(room);
      return;
    }

    const meta = socketMeta.get(ws);
    if (!meta) return;
    const room = rooms.get(meta.code);
    if (!room) return;

    const shooter = room.players[meta.index];
    const targetIndex = meta.index === 0 ? 1 : 0;
    const target = room.players[targetIndex];

    if (msg.type === 'shield' && room.phase === 'playing' && shooter) {
      const now = Date.now();
      shooter.shieldActive = true;
      shooter.shieldUntil = now + 2200;
      broadcast(room, { type: 'shield', by: meta.index, until: shooter.shieldUntil });
      broadcast(room, { type: 'state', room: snapshot(room) });
      return;
    }

    if (msg.type === 'shoot' && room.phase === 'playing' && shooter && target) {
      const now = Date.now();
      const zone = msg.zone === 'head' ? 'head' : msg.zone === 'body' ? 'body' : 'miss';
      const locked = Boolean(msg.locked) && zone !== 'miss';

      // Rate-limit rapid spam (180ms minimum between damaging hits)
      let dmg = 0;
      let blocked = false;
      if (locked && now - target.lastHitAt >= 180) {
        if (target.shieldActive && now < target.shieldUntil) {
          blocked = true;
        } else {
          dmg = zone === 'head' ? 18 : 10;
          target.hp = Math.max(0, target.hp - dmg);
          target.lastHitAt = now;
        }
      }

      broadcast(room, {
        type: 'hit_event',
        by: meta.index,
        target: targetIndex,
        zone,
        dmg,
        blocked,
        targetHp: target.hp,
      });

      if (target.hp <= 0) {
        finishRound(room, meta.index);
      } else {
        broadcast(room, { type: 'state', room: snapshot(room) });
      }
      return;
    }

    if (msg.type === 'rematch' && room.phase === 'ended' && shooter) {
      shooter.rematchReady = true;
      if (room.players[0]?.rematchReady && room.players[1]?.rematchReady) {
        startRound(room);
      } else {
        broadcast(room, { type: 'state', room: snapshot(room) });
      }
      return;
    }

    if (msg.type === 'leave') {
      leaveRoom(ws);
    }
  });

  ws.on('close', () => leaveRoom(ws));
  ws.on('error', () => leaveRoom(ws));
});

server.listen(PORT, () => {
  console.log(`[ar-laser-tag-pvp] live on http://localhost:${PORT} (ws path: /ws)`);
});
