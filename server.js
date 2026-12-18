// DCU Get Together - anonymous 1-to-1 random chat server
// Developer: RK Parvej
// Chats are kept in server memory for up to 7 days so the admin can review them.
// Users are told this on the home page, in the rules and in every chat.
const express = require("express");
const http = require("http");
const path = require("path");
const { Server } = require("socket.io");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || "";
const MAX_LEN = 500;
const MSG_LIMIT = 8;
const MSG_WINDOW = 5000;
const VOICE_LIMIT = 6;
const VOICE_WINDOW = 60000;
const VOICE_MAX_BYTES = 1500000;
const REPORTS_TO_BAN = 3;
const AUTO_BAN_MS = 24 * 60 * 60 * 1000;
const KEEP_MS = 7 * 24 * 60 * 60 * 1000;
const MAX_CHATS = 5000;
const MAX_VOICE_STORE = 80 * 1024 * 1024;
const MAX_FEEDBACK = 1000;
const COLLEGE_COUNT = 8;
const DEPT_COUNT = 23;
const SESSION_COUNT = 10;  // index into SESSIONS on the client
const GENDER_COUNT = 3;   // 0 = বলতে চাই না, 1 = ছেলে, 2 = মেয়ে
const PREF_COUNT = 3;     // 0 = যে কারো সাথে, 1 = ছেলেদের সাথে, 2 = মেয়েদের সাথে

const app = express();
const PUBLIC_FILES = ["index.html", "admin.html", "manifest.json", "sw.js", "icon-192.png", "icon-512.png", "maskable-512.png", "apple-touch-icon.png"];
app.get("/", (req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/admin", (req, res) => res.sendFile(path.join(__dirname, "admin.html")));
app.get("/:file", (req, res, next) => PUBLIC_FILES.includes(req.params.file) ? res.sendFile(path.join(__dirname, req.params.file)) : next());
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" }, maxHttpBufferSize: 2e6 });

const waitingPool = [];        // socket ids waiting for a partner
const partners = new Map();
const chatOf = new Map();
const profiles = new Map();    // socket id -> { c, d, s, g }
const prefs = new Map();       // socket id -> matching preference (0/1/2)
const reports = new Map();
const bans = new Map();
const lastSeen = new Map();
const lastVoice = new Map();
const lastReveal = new Map();
const lastFeedback = new Map();
const reactLimit = new Map();
const gLocked = new Set();              // socket ids whose gender is locked (after first find)
const rep = new Map();                  // key -> { clean, bad }  (behavioural reputation)
const getRep = (k) => rep.get(k) || { clean: 0, bad: 0 };
const bumpRep = (k, field, n = 1) => { const r = getRep(k); r[field] += n; rep.set(k, r); };
const trustLevel = (k) => { const r = getRep(k); if (r.bad > 0) return 0; if (r.clean >= 5) return 2; if (r.clean >= 2) return 1; return 0; };
let announcement = "";
const feedbacks = [];

const BAD_WORDS = ["fuck", "bitch", "magi", "khanki", "chudi", "bokachoda", "harami"];
const clean = (t) => {
  let s = String(t).slice(0, MAX_LEN);
  for (const w of BAD_WORDS) s = s.replace(new RegExp(w, "gi"), "*".repeat(w.length));
  return s;
};
const ipOf = (s) => (s.handshake.headers["x-forwarded-for"] || s.handshake.address || "").split(",")[0].trim();
const keyOf = (ip) => crypto.createHash("sha256").update("dcu:" + ip).digest("hex").slice(0, 10);
const isBanned = (ip) => {
  const b = bans.get(ip);
  if (b && b.until > Date.now()) return true;
  if (b) bans.delete(ip);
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
const prof = (id) => profiles.get(id) || { c: 0, d: 0, s: 0, g: 0 };
const prefOf = (id) => prefs.get(id) || 0;
// mutual gender match: each side's preference must be met by the other's gender
function compatible(a, b) {
  const pa = prefOf(a), pb = prefOf(b), ga = prof(a).g, gb = prof(b).g;
  const aOk = pa === 0 || pa === gb;
  const bOk = pb === 0 || pb === ga;
  return aOk && bOk;
}

// ---- stored chats ----
const chats = new Map();
let voiceBytes = 0;
function newChat(sa, sb) {
  const id = crypto.randomBytes(6).toString("hex");
  const side = (s) => ({ sid: s.id, ip: ipOf(s), key: keyOf(ipOf(s)), prof: prof(s.id), name: "", photo: "" });
  chats.set(id, { id, start: Date.now(), end: 0, a: side(sa), b: side(sb), msgs: [], reports: [] });
  chatOf.set(sa.id, id);
  chatOf.set(sb.id, id);
  trimChats();
  return id;
}
function sideOf(chat, sid) { return chat.a.sid === sid ? "a" : chat.b.sid === sid ? "b" : null; }
function logMsg(sid, m) {
  const chat = chats.get(chatOf.get(sid));
  if (!chat) return;
  const s = sideOf(chat, sid);
  if (!s) return;
  m.from = s; m.ts = Date.now();
  if (m.audio) voiceBytes += m.audio.length;
  chat.msgs.push(m);
  if (chat.msgs.length > 2000) chat.msgs.shift();
  while (voiceBytes > MAX_VOICE_STORE) dropOldestVoice();
}
function dropOldestVoice() {
  for (const c of chats.values()) for (const m of c.msgs) if (m.audio) { voiceBytes -= m.audio.length; m.audio = null; m.dropped = true; return; }
  voiceBytes = 0;
}
function endChat(sid) {
  const chat = chats.get(chatOf.get(sid));
  if (chat && !chat.end) chat.end = Date.now();
  chatOf.delete(sid);
}
function forget(chat) { for (const m of chat.msgs) if (m.audio) voiceBytes -= m.audio.length; chats.delete(chat.id); }
function trimChats() {
  const cutoff = Date.now() - KEEP_MS;
  for (const c of chats.values()) if (c.start < cutoff) forget(c);
  while (chats.size > MAX_CHATS) forget(chats.values().next().value);
}
setInterval(trimChats, 60 * 60 * 1000);

// ---- public counters ----
const startedAt = Date.now();
let totalMessages = 0, totalChats = 0, peakOnline = 0, peakAt = 0;
const minuteBuckets = new Array(60).fill(0);
let lastBucket = Math.floor(Date.now() / 1000);
let visitorDay = "", visitorsToday = new Set();
const dhakaDay = () => new Date(Date.now() + 6 * 3600e3).toISOString().slice(0, 10);
function countVisitor(ip) {
  const d = dhakaDay();
  if (d !== visitorDay) { visitorDay = d; visitorsToday = new Set(); }
  visitorsToday.add(crypto.createHash("sha256").update(ip + d).digest("hex").slice(0, 16));
}
function tickBuckets() {
  const now = Math.floor(Date.now() / 1000);
  for (let s = lastBucket + 1; s <= now && s - lastBucket <= 60; s++) minuteBuckets[s % 60] = 0;
  if (now - lastBucket > 60) minuteBuckets.fill(0);
  lastBucket = now;
}
function countMessage() { tickBuckets(); minuteBuckets[lastBucket % 60]++; totalMessages++; }
function perMinute() { tickBuckets(); return minuteBuckets.reduce((a, b) => a + b, 0); }
function statsNow() {
  const byCollege = new Array(COLLEGE_COUNT).fill(0);
  let male = 0, female = 0, other = 0;
  for (const s of io.of("/").sockets.values()) {
    const p = prof(s.id);
    byCollege[p.c]++;
    if (p.g === 1) male++; else if (p.g === 2) female++; else other++;
  }
  const online = io.of("/").sockets.size;
  if (online > peakOnline) { peakOnline = online; peakAt = Date.now(); }
  if (visitorDay !== dhakaDay()) { visitorDay = dhakaDay(); visitorsToday = new Set(); }
  return { total: online, byCollege, gender: { male, female, other }, peak: peakOnline, peakAt, messages: totalMessages, perMinute: perMinute(), visitors: visitorsToday.size, chats: totalChats, since: startedAt };
}
let statsTimer = null;
function broadcastStats() {
  if (statsTimer) return;
  statsTimer = setTimeout(() => { statsTimer = null; io.emit("stats", statsNow()); }, 500);
}

function removeFromPool(id) {
  const i = waitingPool.indexOf(id);
  if (i >= 0) waitingPool.splice(i, 1);
}
function unpair(id, reason) {
  const other = partners.get(id);
  partners.delete(id);
  endChat(id);
  if (other) {
    partners.delete(other);
    endChat(other);
    const sMe = io.sockets.sockets.get(id), sOther = io.sockets.sockets.get(other);
    if (sMe && sOther) {
      const kMe = keyOf(ipOf(sMe)), kOther = keyOf(ipOf(sOther));
      sMe.data.ratee = kOther; sMe.data.rateDone = false;
      sOther.data.ratee = kMe; sOther.data.rateDone = false;
    }
    io.to(other).emit("partner-left", reason || "left");
  }
  removeFromPool(id);
}
function findPartner(socket) {
  unpair(socket.id, "left");
  // find the first waiting person this socket is mutually compatible with
  let matchId = null;
  for (const id of waitingPool) {
    if (id !== socket.id && io.sockets.sockets.get(id) && compatible(socket.id, id)) { matchId = id; break; }
  }
  if (matchId) {
    removeFromPool(matchId);
    const other = io.sockets.sockets.get(matchId);
    partners.set(socket.id, matchId);
    partners.set(matchId, socket.id);
    newChat(socket, other);
    totalChats++;
    broadcastStats();
    socket.emit("matched", { ...prof(matchId), trust: trustLevel(keyOf(ipOf(other))) });
    io.to(matchId).emit("matched", { ...prof(socket.id), trust: trustLevel(keyOf(ipOf(socket))) });
  } else {
    if (!waitingPool.includes(socket.id)) waitingPool.push(socket.id);
    socket.emit("waiting");
  }
}

function banIp(ip, ms, reason) {
  bans.set(ip, { until: Date.now() + ms, reason, at: Date.now() });
  for (const s of io.of("/").sockets.values()) {
    if (ipOf(s) === ip) { s.emit("banned"); unpair(s.id, "left"); s.disconnect(true); }
  }
}

io.on("connection", (socket) => {
  const ip = ipOf(socket);
  if (isBanned(ip)) { socket.emit("banned"); return socket.disconnect(true); }
  countVisitor(ip);
  broadcastStats();
  if (announcement) socket.emit("announce", announcement);

  socket.on("profile", (p) => {
    const prev = profiles.get(socket.id);
    // gender is locked once the user has started matching, so it can't be flipped between matches
    const g = (gLocked.has(socket.id) && prev) ? prev.g : (p && okIndex(p.g, GENDER_COUNT) ? p.g : 0);
    profiles.set(socket.id, {
      c: p && okIndex(p.c, COLLEGE_COUNT) ? p.c : 0,
      d: p && okIndex(p.d, DEPT_COUNT) ? p.d : 0,
      s: p && okIndex(p.s, SESSION_COUNT) ? p.s : 0,
      g,
    });
    if (p && okIndex(p.pref, PREF_COUNT)) prefs.set(socket.id, p.pref);
    broadcastStats();
  });

  socket.on("find", (opt) => {
    if (opt && okIndex(opt.pref, PREF_COUNT)) prefs.set(socket.id, opt.pref);
    gLocked.add(socket.id);   // lock gender for the rest of this session
    findPartner(socket);
  });

  socket.on("message", (payload) => {
    const other = partners.get(socket.id);
    if (!other) return;
    let text = payload, id = "", re = null;
    if (payload && typeof payload === "object") { text = payload.v; id = payload.id; re = payload.re; }
    if (typeof text !== "string" || !text.trim()) return;
    if (limited(lastSeen, socket.id, MSG_LIMIT, MSG_WINDOW)) return socket.emit("slow-down");
    const t = clean(text.trim());
    const mid = (typeof id === "string" && id && id.length <= 24) ? id : crypto.randomBytes(4).toString("hex");
    // reply-quote: flip "self" so the partner sees who really said the quoted line
    const reOut = (re && typeof re === "object" && typeof re.v === "string" && re.v.trim())
      ? { v: clean(re.v).slice(0, 90), self: !re.self } : null;
    io.to(other).emit("message", { id: mid, v: t, re: reOut });
    logMsg(socket.id, { t: "text", v: t, mid, re: re && typeof re === "object" ? { v: String(re.v || "").slice(0, 90) } : null });
    countMessage();
  });

  socket.on("react", (d) => {
    const other = partners.get(socket.id);
    if (!other || !d || typeof d !== "object") return;
    const id = typeof d.id === "string" ? d.id.slice(0, 24) : "";
    const e = typeof d.e === "string" ? d.e.slice(0, 8) : "";
    if (!id) return;
    if (limited(reactLimit, socket.id, 30, 10000)) return;
    io.to(other).emit("react", { id, e });
  });

  socket.on("rate", (good) => {
    const k = socket.data && socket.data.ratee;
    if (!k || socket.data.rateDone) return;
    socket.data.rateDone = true;
    bumpRep(k, good ? "clean" : "bad", 1);
  });

  socket.on("voice", (buf, mime) => {
    const other = partners.get(socket.id);
    if (!other || !Buffer.isBuffer(buf) || buf.length === 0 || buf.length > VOICE_MAX_BYTES) return;
    if (typeof mime !== "string" || !/^audio\/[a-z0-9.+-]+(;\s*codecs=[a-z0-9.,"\s-]+)?$/i.test(mime)) return;
    if (limited(lastVoice, socket.id, VOICE_LIMIT, VOICE_WINDOW)) return socket.emit("slow-down");
    io.to(other).emit("voice", buf, mime);
    logMsg(socket.id, { t: "voice", audio: buf, mime });
    countMessage();
  });

  socket.on("reveal", (p) => {
    const other = partners.get(socket.id);
    if (!other || !p || typeof p !== "object") return;
    const n = typeof p.n === "string" ? clean(p.n.trim()).slice(0, 30) : "";
    const ph = typeof p.p === "string" && p.p.length <= 80000 && /^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(p.p) ? p.p : "";
    if (!n && !ph) return;
    if (limited(lastReveal, socket.id, 3, 60000)) return;
    io.to(other).emit("reveal", { n, p: ph });
    const chat = chats.get(chatOf.get(socket.id));
    const s = chat && sideOf(chat, socket.id);
    if (s) { chat[s].name = n; chat[s].photo = ph; }
    logMsg(socket.id, { t: "reveal", v: n });
  });

  socket.on("feedback", (text, cb) => {
    if (typeof text !== "string" || !text.trim()) return;
    if (limited(lastFeedback, socket.id, 3, 10 * 60 * 1000)) { if (typeof cb === "function") cb(false); return; }
    feedbacks.push({ id: crypto.randomBytes(5).toString("hex"), text: clean(text.trim()).slice(0, 500), prof: prof(socket.id), key: keyOf(ip), ts: Date.now() });
    while (feedbacks.length > MAX_FEEDBACK) feedbacks.shift();
    if (typeof cb === "function") cb(true);
  });

  socket.on("typing", (on) => {
    const other = partners.get(socket.id);
    if (other) io.to(other).emit("typing", on === "rec" ? "rec" : !!on);
  });

  socket.on("end", () => { unpair(socket.id, "left"); socket.emit("ended"); });

  socket.on("report", (reason) => {
    const other = partners.get(socket.id);
    if (!other) return;
    const rs = typeof reason === "string" ? reason.slice(0, 40) : "";
    const chat = chats.get(chatOf.get(socket.id));
    if (chat) chat.reports.push({ by: sideOf(chat, socket.id), reason: rs, ts: Date.now() });
    const os = io.sockets.sockets.get(other);
    if (os) {
      const oip = ipOf(os);
      bumpRep(keyOf(oip), "bad", 2);
      const set = reports.get(oip) || new Set();
      set.add(ip);
      reports.set(oip, set);
      if (set.size >= REPORTS_TO_BAN) { reports.delete(oip); banIp(oip, AUTO_BAN_MS, "৩টি রিপোর্ট (স্বয়ংক্রিয়)"); }
    }
    unpair(socket.id, "left");
    socket.emit("reported");
  });

  socket.on("disconnect", () => {
    unpair(socket.id, "disconnected");
    lastSeen.delete(socket.id);
    lastVoice.delete(socket.id);
    lastReveal.delete(socket.id);
    lastFeedback.delete(socket.id);
    reactLimit.delete(socket.id);
    gLocked.delete(socket.id);
    profiles.delete(socket.id);
    prefs.delete(socket.id);
    broadcastStats();
  });
});

// ---------------- admin ----------------
const admin = io.of("/admin");
const loginTries = new Map();
const pwHash = (s) => crypto.createHash("sha256").update(String(s)).digest();
admin.use((socket, next) => {
  const ip = ipOf(socket);
  if (!ADMIN_PASSWORD) return next(new Error("off"));
  if (limited(loginTries, ip, 6, 10 * 60 * 1000)) return next(new Error("wait"));
  const given = socket.handshake.auth && socket.handshake.auth.pw;
  if (typeof given === "string" && crypto.timingSafeEqual(pwHash(given), pwHash(ADMIN_PASSWORD))) { loginTries.delete(ip); return next(); }
  next(new Error("wrong"));
});

const sideView = (s) => ({ key: s.key, c: s.prof.c, d: s.prof.d, s: s.prof.s, g: s.prof.g, name: s.name, photo: s.photo, online: io.of("/").sockets.has(s.sid), banned: isBanned(s.ip) });
const summary = (c) => ({ id: c.id, start: c.start, end: c.end, live: !c.end, count: c.msgs.length, reports: c.reports.length, a: sideView(c.a), b: sideView(c.b), last: (c.msgs.filter((m) => m.t === "text").slice(-1)[0] || {}).v || "" });

admin.on("connection", (socket) => {
  socket.on("overview", (_, cb) => {
    if (typeof cb !== "function") return;
    const live = [...chats.values()].filter((c) => !c.end).length;
    const reported = [...chats.values()].filter((c) => c.reports.length).length;
    cb({ stats: statsNow(), live, waiting: waitingPool.length, stored: chats.size, reported, voiceMB: Math.round(voiceBytes / 1048576), announcement, feedback: feedbacks.length });
  });

  socket.on("chats", (q, cb) => {
    if (typeof cb !== "function") return;
    q = q || {};
    let list = [...chats.values()].reverse();
    if (q.filter === "live") list = list.filter((c) => !c.end);
    if (q.filter === "reported") list = list.filter((c) => c.reports.length);
    if (typeof q.search === "string" && q.search.trim()) {
      const s = q.search.trim().toLowerCase();
      list = list.filter((c) => c.a.key === s || c.b.key === s || c.msgs.some((m) => m.t !== "voice" && String(m.v).toLowerCase().includes(s)) || (c.a.name + " " + c.b.name).toLowerCase().includes(s));
    }
    const page = Math.max(0, q.page | 0);
    cb({ total: list.length, items: list.slice(page * 50, page * 50 + 50).map(summary) });
  });

  socket.on("chat", (id, cb) => {
    if (typeof cb !== "function") return;
    const c = chats.get(String(id));
    if (!c) return cb(null);
    cb({ ...summary(c), reportsList: c.reports, msgs: c.msgs.map((m) => ({ from: m.from, t: m.t, v: m.v || "", ts: m.ts, audio: m.audio || null, mime: m.mime || "", dropped: !!m.dropped })) });
  });

  socket.on("ban", (q, cb) => {
    const c = q && chats.get(String(q.id));
    const side = c && (q.side === "a" || q.side === "b") ? c[q.side] : null;
    const days = [1, 7, 30, 3650].includes(q && q.days) ? q.days : 1;
    if (!side) return typeof cb === "function" && cb(false);
    banIp(side.ip, days * 86400000, "অ্যাডমিন: " + (typeof q.reason === "string" ? q.reason.slice(0, 100) : ""));
    typeof cb === "function" && cb(true);
  });

  socket.on("bans", (_, cb) => {
    if (typeof cb !== "function") return;
    const now = Date.now();
    cb([...bans.entries()].filter(([, b]) => b.until > now).map(([ip, b]) => ({ key: keyOf(ip), until: b.until, at: b.at, reason: b.reason })));
  });

  socket.on("unban", (key, cb) => {
    for (const ip of bans.keys()) if (keyOf(ip) === key) { bans.delete(ip); reports.delete(ip); }
    typeof cb === "function" && cb(true);
  });

  socket.on("endchat", (id, cb) => {
    const c = chats.get(String(id));
    if (c && !c.end) for (const s of [c.a, c.b]) { const so = io.of("/").sockets.get(s.sid); if (so) { unpair(so.id, "left"); so.emit("ended-by-admin"); } }
    typeof cb === "function" && cb(true);
  });

  socket.on("announce", (text, cb) => {
    announcement = typeof text === "string" ? text.trim().slice(0, 200) : "";
    io.emit("announce", announcement);
    typeof cb === "function" && cb(true);
  });

  socket.on("deletechat", (id, cb) => {
    const c = chats.get(String(id));
    if (c) forget(c);
    typeof cb === "function" && cb(true);
  });

  socket.on("feedbacks", (_, cb) => {
    if (typeof cb !== "function") return;
    cb([...feedbacks].reverse().slice(0, 200));
  });

  socket.on("delfeedback", (id, cb) => {
    const i = feedbacks.findIndex((f) => f.id === String(id));
    if (i >= 0) feedbacks.splice(i, 1);
    typeof cb === "function" && cb(true);
  });

  socket.on("clearfeedback", (_, cb) => { feedbacks.length = 0; typeof cb === "function" && cb(true); });
});

setInterval(broadcastStats, 10000);

server.listen(PORT, () => console.log("DCU Get Together running on port " + PORT + (ADMIN_PASSWORD ? " (admin on)" : " (admin off: set ADMIN_PASSWORD)")));
