// Cutter Ops relay server
//
// Minimal WebSocket relay so Cutter Ops multiplayer works without direct
// peer-to-peer connections (which needed UPnP/NAT-PMP or manual port
// forwarding on the host's router - not reliable enough across real
// networks). Both the hosting app and every joining app now make an
// OUTBOUND connection to this server instead - deploy this once (e.g. on
// Railway - see ../README.md) and everyone in the group points at the same
// URL plus whatever join code the host generates that session.
//
// Protocol: connect to wss://<this server>/ws?code=XXXXXX&role=host|join
//   - "host" for the one app instance actually running the vessel
//     simulation. Any message the host sends is forwarded to every
//     "join" socket currently in that same code's room.
//   - "join" for everyone else. Any message a join socket sends is
//     forwarded to that room's host (not used by the app today, but the
//     relay supports it either direction in case a future feature needs
//     joiners to send anything back).
//   - A join socket immediately receives {type:"roomStatus", hasHost:bool}
//     and again whenever that changes, so the app can show "waiting for
//     host" instead of just looking connected with no data.
//   - If a new "host" connects with a code that already has an active
//     host, the old one is closed - supports the host app reconnecting
//     after a network blip without needing a fresh code.
//
// No accounts, no persistence, nothing written to disk - rooms are purely
// in-memory and cleaned up once both the host and every joiner have left.
// The only thing scoping a session to "your group" is the join code, so
// keep your relay's URL private to the people you actually fly with.

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

// code -> { host: ws|null, clients: Set<ws> }
const rooms = new Map();

function getOrCreateRoom(code) {
  let room = rooms.get(code);
  if (!room) {
    room = { host: null, clients: new Set() };
    rooms.set(code, room);
  }
  return room;
}

function cleanupIfEmpty(code) {
  const room = rooms.get(code);
  if (room && !room.host && room.clients.size === 0) rooms.delete(code);
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    try { ws.send(JSON.stringify(obj)); } catch { /* best effort */ }
  }
}

function broadcastRoomStatus(code) {
  const room = rooms.get(code);
  if (!room) return;
  for (const c of room.clients) safeSend(c, { type: 'roomStatus', hasHost: !!room.host });
}

function notifyHostClientCount(code) {
  const room = rooms.get(code);
  if (!room) return;
  safeSend(room.host, { type: 'clientCount', count: room.clients.size });
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Cutter Ops relay is running.\n');
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const code = (url.searchParams.get('code') || '').trim().toUpperCase();
  const role = (url.searchParams.get('role') || '').trim().toLowerCase();

  if (!code || (role !== 'host' && role !== 'join')) {
    ws.close(4000, 'Missing or invalid code/role');
    return;
  }

  const room = getOrCreateRoom(code);

  if (role === 'host') {
    // A new host for this code takes over - lets the host app reconnect
    // after a network blip without needing a different code.
    if (room.host && room.host !== ws && room.host.readyState === room.host.OPEN) {
      room.host.close(4001, 'Replaced by a new host connection');
    }
    room.host = ws;
    notifyHostClientCount(code);
    broadcastRoomStatus(code);

    ws.on('message', (data) => {
      const text = data.toString();
      for (const c of room.clients) {
        if (c.readyState === c.OPEN) {
          try { c.send(text); } catch { /* best effort */ }
        }
      }
    });

    ws.on('close', () => {
      if (room.host === ws) {
        room.host = null;
        broadcastRoomStatus(code);
      }
      cleanupIfEmpty(code);
    });
  } else {
    room.clients.add(ws);
    safeSend(ws, { type: 'roomStatus', hasHost: !!room.host });
    notifyHostClientCount(code);

    ws.on('message', (data) => {
      if (room.host && room.host.readyState === room.host.OPEN) {
        try { room.host.send(data.toString()); } catch { /* best effort */ }
      }
    });

    ws.on('close', () => {
      room.clients.delete(ws);
      notifyHostClientCount(code);
      cleanupIfEmpty(code);
    });
  }
});

server.listen(PORT, () => {
  console.log(`Cutter Ops relay listening on port ${PORT}`);
});
