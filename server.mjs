import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { readFile, mkdir, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { WebSocket, WebSocketServer } from "ws";

const savePath = process.env.WORLD_SAVE_PATH;
const rooms = new Map();
if (savePath) {
  try {
    const records = JSON.parse(await readFile(savePath, "utf8"));
    for (const [code, edits] of records)
      rooms.set(code, { edits: new Map(edits), players: new Map() });
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
  }
}
let changed = false,
  writing = false;
async function save() {
  if (!savePath || !changed || writing) return;
  writing = true;
  changed = false;
  try {
    await mkdir(dirname(savePath), { recursive: true });
    await writeFile(
      savePath + ".tmp",
      JSON.stringify([...rooms].map(([code, room]) => [code, [...room.edits]])),
    );
    await rename(savePath + ".tmp", savePath);
  } catch (error) {
    changed = true;
    console.error("World save failed", error.message);
  } finally {
    writing = false;
  }
}
if (savePath) setInterval(save, 2000).unref();

const server = createServer((req, res) => {
  res.writeHead(req.url === "/" || req.url === "/health" ? 200 : 404, {
    "Content-Type": "application/json",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify({ game: "Evergreen Frontier", protocol: 1 }));
});
const sockets = new WebSocketServer({
  server,
  path: "/game",
  maxPayload: 2048,
});
function send(socket, message) {
  if (socket.readyState === WebSocket.OPEN && socket.bufferedAmount < 256_000)
    socket.send(JSON.stringify(message));
  else if (socket.readyState === WebSocket.OPEN) socket.terminate();
}
function broadcast(room, message, except) {
  for (const peer of room.players.keys())
    if (peer !== except) send(peer, message);
}
const position = (n) => Number.isFinite(n) && Math.abs(n) < 1_000_000;
const blockId = (n) => Number.isInteger(n) && n >= 0 && n <= 18 && n !== 13;
const heartbeat = setInterval(() => {
  for (const socket of sockets.clients) {
    if (!socket.alive) socket.terminate();
    else {
      socket.alive = false;
      socket.ping();
    }
  }
}, 25000);
heartbeat.unref();

sockets.on("connection", (socket) => {
  if (sockets.clients.size > 128) {
    socket.close(1013, "Server full");
    return;
  }
  const id = randomUUID();
  let room,
    player,
    messages = 0,
    windowStart = Date.now();
  const joinTimeout = setTimeout(
    () => socket.close(1008, "Join timed out"),
    12000,
  );
  socket.alive = true;
  socket.on("pong", () => {
    socket.alive = true;
  });
  socket.on("error", () => socket.terminate());
  socket.on("close", () => {
    clearTimeout(joinTimeout);
    if (!room) return;
    room.players.delete(socket);
    broadcast(room, { type: "leave", id });
  });
  socket.on("message", (bytes, binary) => {
    if (binary) return;
    const now = Date.now();
    if (now - windowStart >= 1000) {
      messages = 0;
      windowStart = now;
    }
    if (++messages > 50) {
      socket.close(1008, "Too many messages");
      return;
    }
    let m;
    try {
      m = JSON.parse(bytes);
    } catch {
      return;
    }
    if (!m || typeof m !== "object") return;
    if (!room) {
      if (
        m.type !== "join" ||
        m.protocol !== 1 ||
        typeof m.room !== "string" ||
        !/^[A-Z0-9-]{3,24}$/.test(m.room)
      ) {
        socket.close(1008, "Invalid room or game version");
        return;
      }
      let target = rooms.get(m.room);
      if (!target) {
        if (rooms.size >= 64) {
          socket.close(1013, "Room limit reached");
          return;
        }
        target = { edits: new Map(), players: new Map() };
        rooms.set(m.room, target);
      }
      if (target.players.size >= 12) {
        socket.close(1013, "Room full");
        return;
      }
      clearTimeout(joinTimeout);
      room = target;
      player = {
        id,
        name:
          String(m.name ?? "")
            .replace(/[^\p{L}\p{N} _-]/gu, "")
            .trim()
            .slice(0, 18) || "Explorer",
        pose: null,
      };
      room.players.set(socket, player);
      send(socket, {
        type: "welcome",
        id,
        edits: [...room.edits.values()],
        players: [...room.players.values()],
      });
      broadcast(
        room,
        { type: "players", players: [...room.players.values()] },
        socket,
      );
      return;
    }
    if (
      m.type === "pose" &&
      Array.isArray(m.pose) &&
      m.pose.length === 4 &&
      m.pose.every(position)
    ) {
      player.pose = m.pose;
      broadcast(room, { type: "pose", ...player }, socket);
    }
    if (m.type !== "edit") return;
    const { x, y, z, from, to, seq } = m;
    const key = x + "," + y + "," + z;
    const entry = room.edits.get(key);
    const current = entry?.[3] ?? from;
    const valid =
      [x, y, z].every((n) => position(n) && Number.isInteger(n)) &&
      y > 0 &&
      y < 52 &&
      blockId(from) &&
      blockId(to) &&
      from !== to &&
      (to === 0 || ((from === 0 || from === 10 || from === 12) && to !== 12)) &&
      (entry || room.edits.size < 12000) &&
      player.pose &&
      Math.hypot(
        x + 0.5 - player.pose[0],
        y + 0.5 - (player.pose[1] + 1.58),
        z + 0.5 - player.pose[2],
      ) < 8;
    if (!valid || current !== from) {
      send(socket, { type: "denied", seq, edit: entry });
      return;
    }
    const edit = [x, y, z, to];
    room.edits.set(key, edit);
    changed = true;
    broadcast(room, { type: "edit", id, seq, edit });
  });
});
server.listen(Number(process.env.PORT || 3000), "0.0.0.0", () =>
  console.log("Evergreen Frontier server listening", server.address().port),
);
