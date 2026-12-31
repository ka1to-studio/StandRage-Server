// StandRage multiplayer server v5 (разминка 30 с, матч 5 минут, игрок сам выбирает сторону) — Командный бой (TDM) 5 на 5 + совместимость со старым протоколом (join {room}).
// Клиент сообщает позицию и попадания, сервер ведёт команды, здоровье, убийства, респавн, счёт и конец матча.
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 3000);
const LEGACY_MAX = 16;                       // комнаты старого формата (join {room})
const TDM = { max: 10, side: 5, duration: 300000, warmup: 30000, respawn: 3000, endPause: 12000 };
const rooms = new Map();                     // name -> room
let roomSeq = 1;

const makeId = () => crypto.randomBytes(4).toString("hex");
const safeText = (v, max = 180) => String(v ?? "").replace(/[<>&"'`\\]/g, "").trim().slice(0, max);
const finite = v => Number.isFinite(Number(v));
const clamp = (v, a, b) => Math.max(a, Math.min(b, Number(v)));

function send(ws, data) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); }
function broadcast(room, data, except = null) {
  const payload = JSON.stringify(data);
  for (const p of room.players.values()) if (p.ws !== except && p.ws.readyState === WebSocket.OPEN) p.ws.send(payload);
}
const pub = p => ({ id: p.id, name: p.name, team: p.team, x: p.x, y: p.y, z: p.z, rotation: p.rotation, pitch: p.pitch, crouch: p.crouch, w: p.w, mv: p.mv, hp: p.hp, alive: p.alive, kills: p.kills, deaths: p.deaths });
const snapshot = room => [...room.players.values()].map(pub);
const board = room => [...room.players.values()].map(p => ({ name: p.name, team: p.team, kills: p.kills, deaths: p.deaths })).sort((a, b) => b.kills - a.kills);

function newRoom(name, mode) {
  const room = { name, mode, players: new Map(), lobby: new Map(), score: { A: 0, B: 0 }, state: "live", timers: new Set() };
  rooms.set(name, room); return room;
}
// left — сколько осталось самого матча (без разминки), warm — сколько ещё идёт разминка
const warmLeft = room => room.warmEnd ? Math.max(0, (room.warmEnd - Date.now()) / 1000) : TDM.warmup / 1000;
const secondsLeft = room => room.endsAt ? Math.max(0, Math.min(TDM.duration, room.endsAt - Date.now()) / 1000) : TDM.duration / 1000;
function startMatch(room) {   // конец разминки: счёт с нуля, все живы
  if (room.state !== "live") return; room.warm = false; room.score = { A: 0, B: 0 };
  for (const p of room.players.values()) Object.assign(p, { kills: 0, deaths: 0, hp: 100, alive: true });
  broadcast(room, { type: "warmup_end", score: room.score, left: secondsLeft(room) });
}
function findTdmRoom() {
  let best = null;
  for (const r of rooms.values()) if (r.mode === "tdm" && r.state === "live" && secondsLeft(r) > 30 && r.players.size + r.lobby.size < TDM.max) { if (!best || r.players.size + r.lobby.size > best.players.size + best.lobby.size) best = r; }
  return best || newRoom("tdm-" + roomSeq++, "tdm");
}
function pickTeam(room) {
  let a = 0, b = 0; for (const p of room.players.values()) p.team === "A" ? a++ : b++;
  return a < b ? "A" : b < a ? "B" : (Math.random() < 0.5 ? "A" : "B");
}
function later(room, ms, fn) { const t = setTimeout(() => { room.timers.delete(t); fn(); }, ms); room.timers.add(t); }
function dropRoomIfEmpty(room) { if (room.players.size === 0 && room.lobby.size === 0) { for (const t of room.timers) clearTimeout(t); rooms.delete(room.name); } }

function endMatch(room, winner) {
  if (room.state !== "live") return; room.state = "ended";
  broadcast(room, { type: "match_end", winner, score: room.score, board: board(room) });
  later(room, TDM.endPause, () => { room.state = "closed"; dropRoomIfEmpty(room); });
}

const teamCount = (room, t) => [...room.players.values()].filter(p => p.team === t).length;
const lobbyState = room => ({ type: "lobby", room: room.name, mode: room.mode, players: snapshot(room), score: room.score, left: secondsLeft(room), warm: room.endsAt ? warmLeft(room) : 0 });
function updateLobby(room) { for (const p of room.lobby.values()) send(p.ws, lobbyState(room)); }

// посадить игрока в команду: ему «joined», остальным «player_joined»
function enter(r, player, team) {
  player.room = r; player.team = team;
  if (r.mode === "tdm" && !r.endsAt) {   // отсчёт идёт с входа первого игрока
    r.warm = true; r.warmEnd = Date.now() + TDM.warmup; r.endsAt = r.warmEnd + TDM.duration;
    later(r, TDM.warmup, () => startMatch(r));
    later(r, TDM.warmup + TDM.duration, () => endMatch(r, r.score.A === r.score.B ? null : r.score.A > r.score.B ? "A" : "B"));
  }
  Object.assign(player, { x: 0, y: 0, z: 0, rotation: 0, pitch: 0, hp: 100, alive: true, kills: 0, deaths: 0 });
  r.players.set(player.id, player);
  send(player.ws, { type: "joined", room: r.name, mode: r.mode, you: { id: player.id, team }, players: snapshot(r), score: r.score, left: secondsLeft(r), warm: r.warm ? warmLeft(r) : 0 });
  broadcast(r, { type: "player_joined", player: pub(player) }, player.ws);
  broadcast(r, { type: "online", count: r.players.size });
  updateLobby(r);
}

function leave(player) {
  const room = player.room; if (!room) return;
  player.room = null;
  if (room.lobby.delete(player.id)) return dropRoomIfEmpty(room);
  room.players.delete(player.id);
  broadcast(room, { type: "player_left", id: player.id });
  broadcast(room, { type: "online", count: room.players.size });
  updateLobby(room);
  dropRoomIfEmpty(room);
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8", "access-control-allow-origin": "*" });
    return res.end(JSON.stringify({ status: "ok", game: "StandRage", version: 5, online: [...rooms.values()].reduce((n, r) => n + r.players.size, 0), rooms: rooms.size }));
  }
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("StandRage multiplayer server is running.");
});

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 4096 });

wss.on("connection", ws => {
  ws.isAlive = true; ws.on("pong", () => { ws.isAlive = true; });
  const player = { id: makeId(), name: "Player", team: "A", room: null, ws, x: 0, y: 0, z: 0, rotation: 0, pitch: 0, crouch: false, w: "", mv: 0, hp: 100, alive: true, kills: 0, deaths: 0, lastMove: 0, lastShot: 0, dmgBudget: 0, dmgT: Date.now() };
  send(ws, { type: "welcome", id: player.id, game: "StandRage", version: 5 });

  ws.on("message", raw => {
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;
    const room = player.room;

    if (msg.type === "join") {
      if (room) leave(player);
      let r;
      if (msg.mode === "tdm") r = findTdmRoom();
      else {   // старый формат: свободная комната по имени
        const key = safeText(msg.room, 24).toLowerCase() || "main";
        r = rooms.get(key) || newRoom(key, "legacy");
        if (r.players.size >= LEGACY_MAX) return send(ws, { type: "error", message: "Комната заполнена." });
      }
      player.name = safeText(msg.name, 20) || "Player";
      if (r.mode === "tdm" && msg.pick) { player.room = r; r.lobby.set(player.id, player); send(ws, lobbyState(r)); return; }
      enter(r, player, r.mode === "tdm" ? pickTeam(r) : "A");
      return;
    }
    if (!room) return;

    if (room.lobby.has(player.id)) {   // пока сторона не выбрана, принимаем только выбор
      if (msg.type !== "team" || (msg.team !== "A" && msg.team !== "B")) return;
      const r = room.state === "live" ? room : findTdmRoom();   // матч успел закончиться — в новый
      if (teamCount(r, msg.team) >= TDM.side) return send(ws, { type: "team_full" });
      room.lobby.delete(player.id); enter(r, player, msg.team); if (r !== room) dropRoomIfEmpty(room);
      return;
    }

    if (msg.type === "move") {
      const now = Date.now(); if (now - player.lastMove < 25) return; player.lastMove = now;
      if (!player.alive) return;
      if (![msg.x, msg.y, msg.z, msg.rotation].every(finite)) return;
      player.x = clamp(msg.x, -1000, 1000); player.y = clamp(msg.y, -200, 200); player.z = clamp(msg.z, -1000, 1000);
      player.rotation = clamp(msg.rotation, -Math.PI * 100, Math.PI * 100);
      player.pitch = finite(msg.pitch) ? clamp(msg.pitch, -1.6, 1.6) : 0; player.crouch = !!msg.crouch; player.mv = msg.mv ? 1 : 0; player.w = safeText(msg.w, 24);
      broadcast(room, { type: "player_moved", player: pub(player) }, ws);
      return;
    }

    if (msg.type === "shot" && room.mode === "tdm" && player.alive) {
      const now = Date.now(); if (now - player.lastShot < 40) return; player.lastShot = now;
      if (![msg.ox, msg.oy, msg.oz, msg.hx, msg.hy, msg.hz].every(finite)) return;
      broadcast(room, { type: "shot", id: player.id, ox: +msg.ox, oy: +msg.oy, oz: +msg.oz, hx: +msg.hx, hy: +msg.hy, hz: +msg.hz, w: safeText(msg.w, 24) }, ws);
      return;
    }

    if (msg.type === "hit" && room.mode === "tdm" && room.state === "live") {
      const target = room.players.get(String(msg.target));
      if (!target || target === player || !player.alive || !target.alive || target.team === player.team) return;
      // защита: не больше ~1400 урона в секунду на игрока, дальность и размер урона ограничены
      const now = Date.now(); player.dmgBudget = Math.max(0, player.dmgBudget - (now - player.dmgT) * 1.4); player.dmgT = now;
      const dmg = clamp(Math.round(Number(msg.dmg) || 0), 1, 300);
      if (player.dmgBudget + dmg > 900) return; player.dmgBudget += dmg;
      if (Math.hypot(player.x - target.x, player.z - target.z) > 220) return;
      target.hp -= dmg;
      const head = !!msg.head, w = safeText(msg.w, 24);
      if (target.hp > 0) { broadcast(room, { type: "damage", target: target.id, by: player.id, hp: target.hp, head }); return; }
      target.hp = 0; target.alive = false; if (!room.warm) { target.deaths++; player.kills++; room.score[player.team]++; }
      broadcast(room, { type: "damage", target: target.id, by: player.id, hp: 0, head });
      broadcast(room, { type: "kill", killer: player.id, victim: target.id, w, head, score: room.score });
      later(room, TDM.respawn, () => {
        if (room.state !== "live" || !room.players.has(target.id) || target.alive) return;
        target.alive = true; target.hp = 100; broadcast(room, { type: "respawn", id: target.id });
      });
      return;
    }

    if (msg.type === "chat") {
      const text = safeText(msg.text, 180); if (!text) return;
      broadcast(room, { type: "chat", id: player.id, name: player.name, text, at: Date.now() });
    }
  });

  ws.on("close", () => leave(player));
  ws.on("error", () => {});
});

setInterval(() => { for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; try { ws.ping(); } catch {} } }, 20000);

server.listen(PORT, () => console.log(`StandRage server v5 listening on port ${PORT}`));
