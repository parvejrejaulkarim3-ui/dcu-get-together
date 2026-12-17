// DCU Get Together - anonymous 1-to-1 random chat server
// Developer: RK Parvej
const express = require("express");
const http = require("http");
const path = require("path");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 3000;
const MAX_LEN = 500;
const MSG_LIMIT = 8;
const MSG_WINDOW = 5000;
const VOICE_LIMIT = 6;
const VOICE_WINDOW = 60000;
const VOICE_MAX_BYTES = 1500000;
const REPORTS_TO_BAN = 3;
const BAN_MS = 24 * 60 * 60 * 1000;
const COLLEGE_COUNT = 8;
const DEPT_COUNT = 23;

const app = express();
const PUBLIC_FILES = ["index.html", "manifest.json", "sw.js", "icon-192.png", "icon-512.png", "maskable-512.png", "apple-touch-icon.png"];
app.get("/", (req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/:file", (req, res, next) => PUBLIC_FILES.includes(req.params.file) ? res.sendFile(path.join(__dirname, req.params.file)) : next());
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" }, maxHttpBufferSize: 2e6 });

let waiting = null;
const partners = new Map();
const profiles = new Map();
const reports = new Map();
const bans = new Map();
const lastSeen = new Map();
const lastVoice = new Map();

const BAD_WORDS = ["fuck", "bitch", "magi", "khanki", "chudi", "bokachoda", "harami"];
const clean = (t) => {
  let s = String(t).slice(0, MAX_LEN);
  for (const w of BAD_WORDS) s = s.replace(new RegExp(w, "gi"), "*".repeat(w.length));
  return s;
};
const ipOf = (s) => (s.handshake.headers["x-forwarded-for"] || s.handshake.address || "").split(",")[0].trim();
const isBanned = (ip) => {
  const t = bans.get(ip);
  if (t && t > Date.now()) return true;
  if (t) bans.delete(ip);
  return false;
};
const okIndex = (v, n) => Number.isInteger(v) && v >= 0 && v < n;
const limited = (map, id, max, windowMs) => {
  const now = Date.now();
  const times = (map.get(id) || []).filter((t) => now - t < windowMs);
  if (times.length >= max) return true;
  times.push(now);
  map.set(id, times);
  return false;
};

let statsTimer = null;
function broadcastStats() {
  if (statsTimer) return;
  statsTimer = setTimeout(() => {
    statsTimer = null;
    const byCollege = new Array(COLLEGE_COUNT).fill(0);
    for (const s of io.sockets.sockets.values()) byCollege[(profiles.get(s.id) || { c: 0 }).c]++;
    io.emit("stats", { total: io.engine.clientsCount, byCollege });
  }, 500);
}

function unpair(id, reason) {
  const other = partners.get(id);
  partners.delete(id);
  if (other) {
    partners.delete(other);
    io.to(other).emit("partner-left", reason || "left");
  }
  if (waiting === id) waiting = null;
}

function findPartner(socket) {
  unpair(socket.id, "left");
  if (waiting && waiting !== socket.id && io.sockets.sockets.get(waiting)) {
    const other = waiting;
    waiting = null;
    partners.set(socket.id, other);
    partners.set(other, socket.id);
    socket.emit("matched", profiles.get(other) || { c: 0, d: 0 });
    io.to(other).emit("matched", profiles.get(socket.id) || { c: 0, d: 0 });
  } else {
    waiting = socket.id;
    socket.emit("waiting");
  }
}

io.on("connection", (socket) => {
  const ip = ipOf(socket);
  if (isBanned(ip)) {
    socket.emit("banned");
    return socket.disconnect(true);
  }
  broadcastStats();

  socket.on("profile", (p) => {
    const c = p && okIndex(p.c, COLLEGE_COUNT) ? p.c : 0;
    const d = p && okIndex(p.d, DEPT_COUNT) ? p.d : 0;
    profiles.set(socket.id, { c, d });
    broadcastStats();
  });

  socket.on("find", () => findPartner(socket));

  socket.on("message", (text) => {
    const other = partners.get(socket.id);
    if (!other || typeof text !== "string" || !text.trim()) return;
    if (limited(lastSeen, socket.id, MSG_LIMIT, MSG_WINDOW)) return socket.emit("slow-down");
    io.to(other).emit("message", clean(text.trim()));
  });

  socket.on("voice", (buf, mime) => {
    const other = partners.get(socket.id);
    if (!other || !Buffer.isBuffer(buf) || buf.length === 0 || buf.length > VOICE_MAX_BYTES) return;
    if (typeof mime !== "string" || !/^audio\/[a-z0-9.+-]+(;\s*codecs=[a-z0-9.,"\s-]+)?$/i.test(mime)) return;
    if (limited(lastVoice, socket.id, VOICE_LIMIT, VOICE_WINDOW)) return socket.emit("slow-down");
    io.to(other).emit("voice", buf, mime);
  });

  socket.on("typing", (on) => {
    const other = partners.get(socket.id);
    if (other) io.to(other).emit("typing", on === "rec" ? "rec" : !!on);
  });

  socket.on("end", () => {
    unpair(socket.id, "left");
    socket.emit("ended");
  });

  socket.on("report", () => {
    const other = partners.get(socket.id);
    if (!other) return;
    const os = io.sockets.sockets.get(other);
    if (os) {
      const oip = ipOf(os);
      const set = reports.get(oip) || new Set();
      set.add(ip);
      reports.set(oip, set);
      if (set.size >= REPORTS_TO_BAN) {
        bans.set(oip, Date.now() + BAN_MS);
        reports.delete(oip);
        os.emit("banned");
        unpair(other, "left");
        os.disconnect(true);
      }
    }
    unpair(socket.id, "left");
    socket.emit("reported");
  });

  socket.on("disconnect", () => {
    unpair(socket.id, "disconnected");
    lastSeen.delete(socket.id);
    lastVoice.delete(socket.id);
    profiles.delete(socket.id);
    broadcastStats();
  });
});

server.listen(PORT, () => console.log("DCU Get Together running on port " + PORT));
