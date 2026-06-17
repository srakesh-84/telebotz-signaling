const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const rooms = new Map(); // roomId -> Set<{ ws, userId }>

function getRoomPeers(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
  }
  return rooms.get(roomId);
}

function peersExcept(roomId, senderWs) {
  const peers = [];
  for (const peer of getRoomPeers(roomId)) {
    if (peer.ws !== senderWs && peer.ws.readyState === 1) {
      peers.push(peer);
    }
  }
  return peers;
}

function sendJson(ws, message) {
  if (ws.readyState === 1) {
    ws.send(JSON.stringify(message));
  }
}

function removePeer(ws) {
  for (const [roomId, peers] of rooms.entries()) {
    for (const peer of peers) {
      if (peer.ws === ws) {
        peers.delete(peer);
        const remaining = peersExcept(roomId, ws);
        for (const other of remaining) {
          sendJson(other.ws, {
            type: "peer-left",
            roomId,
            userId: peer.userId,
            payload: { userId: peer.userId },
          });
        }
        if (peers.size === 0) {
          rooms.delete(roomId);
        }
        console.log(`Left: ${peer.userId} from ${roomId}`);
        return;
      }
    }
  }
}

const server = http.createServer((_req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Telepresence signaling server\n");
});

const wss = new WebSocketServer({ server, path: "/ws" });

wss.on("connection", (ws) => {
  let joinedRoomId = null;
  let joinedUserId = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      sendJson(ws, { type: "error", message: "Invalid JSON" });
      return;
    }

    const { type, roomId, userId, payload = {} } = msg;

    if (type === "join") {
      joinedRoomId = roomId || payload.roomId;
      joinedUserId = userId || payload.userId;

      if (!joinedRoomId || !joinedUserId) {
        sendJson(ws, { type: "error", message: "Missing roomId or userId" });
        return;
      }

      const existingPeers = peersExcept(joinedRoomId, ws);
      getRoomPeers(joinedRoomId).add({ ws, userId: joinedUserId });

      sendJson(ws, {
        type: "room-state",
        roomId: joinedRoomId,
        userId: joinedUserId,
        payload: {
          peers: existingPeers.map((peer) => peer.userId),
        },
      });

      for (const peer of existingPeers) {
        sendJson(peer.ws, {
          type: "peer-joined",
          roomId: joinedRoomId,
          userId: joinedUserId,
          payload: { userId: joinedUserId },
        });
      }

      console.log(`Joined: ${joinedUserId} -> ${joinedRoomId} (${existingPeers.length + 1} in room)`);
      return;
    }

    if (!roomId || !userId) {
      sendJson(ws, { type: "error", message: "Missing roomId or userId" });
      return;
    }

    for (const peer of peersExcept(roomId, ws)) {
      sendJson(peer.ws, { type, roomId, userId, payload });
    }
  });

  ws.on("close", () => removePeer(ws));
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Signaling server running at ws://0.0.0.0:${PORT}/ws`);
  console.log("Android emulator URL: ws://10.0.2.2:" + PORT + "/ws");
});
