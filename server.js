const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 2e3 });

app.set("trust proxy", true);
app.use(express.static(__dirname + "/public"));

const BAN_MS = 24 * 60 * 60 * 1000; // 24 h
const REPORTS_BEFORE_BAN = 3;
const MAX_LEN = 500;

const reports = new Map(); // ip -> nombre de signalements
const bans = new Map(); // ip -> fin du bannissement
let waiting = null; // socket en attente

const ipOf = (s) =>
  (s.handshake.headers["x-forwarded-for"] || s.handshake.address || "").split(",")[0].trim();
const isBanned = (ip) => bans.has(ip) && bans.get(ip) > Date.now();
const broadcastCount = () => io.emit("online", io.engine.clientsCount);

function leave(socket, notify = true) {
  if (waiting === socket) waiting = null;
  const partner = socket.partner;
  if (partner) {
    partner.partner = null;
    socket.partner = null;
    if (notify) partner.emit("partner_left");
  }
}

io.on("connection", (socket) => {
  const ip = ipOf(socket);
  if (isBanned(ip)) {
    socket.emit("banned");
    return socket.disconnect(true);
  }
  broadcastCount();

  let lastMsg = 0;

  socket.on("find", (data) => {
    if (!data || data.adult !== true) return; // confirmation 18+ obligatoire
    leave(socket);
    if (waiting && waiting !== socket && waiting.connected) {
      const other = waiting;
      waiting = null;
      socket.partner = other;
      other.partner = socket;
      socket.emit("matched");
      other.emit("matched");
    } else {
      waiting = socket;
      socket.emit("waiting");
    }
  });

  socket.on("message", (text) => {
    if (!socket.partner || typeof text !== "string") return;
    const now = Date.now();
    if (now - lastMsg < 400) return; // anti-spam
    lastMsg = now;
    const clean = text.trim().slice(0, MAX_LEN);
    if (clean) socket.partner.emit("message", clean);
  });

  socket.on("typing", () => socket.partner && socket.partner.emit("typing"));

  socket.on("report", () => {
    if (!socket.partner) return;
    const target = socket.partner;
    const tip = ipOf(target);
    const n = (reports.get(tip) || 0) + 1;
    reports.set(tip, n);
    console.log(`[SIGNALEMENT] ${tip} (${n}/${REPORTS_BEFORE_BAN})`);
    if (n >= REPORTS_BEFORE_BAN) {
      bans.set(tip, Date.now() + BAN_MS);
      reports.delete(tip);
      target.emit("banned");
      target.disconnect(true);
    }
    leave(socket, false);
    socket.emit("reported");
  });

  socket.on("leave", () => leave(socket));

  socket.on("disconnect", () => {
    leave(socket);
    broadcastCount();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Waxtaan Sénégal en ligne sur le port ${PORT}`));
