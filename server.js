// Forjami Live Relay — zero-dependency WebSocket -> ffmpeg -> RTMP/RTMPS.
// Stream keys: memory only for the session, never logged, never saved.
const http = require("http");
const crypto = require("crypto");
const { spawn } = require("child_process");

const PORT = +(process.env.PORT || 8080);
const SECRET = process.env.RELAY_SECRET || crypto.randomBytes(32).toString("hex");
const MAX_SESSIONS = +(process.env.MAX_SESSIONS || 1);
const MAX_MS = +(process.env.MAX_LIVE_MS || 4 * 3600 * 1000);
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS ||
  "https://forjami-zahidstack.vercel.app,https://zahidstack-live.vercel.app,https://zahidstack-studio.vercel.app,http://127.0.0.1:8901,http://localhost:8901")
  .split(",").map(s => s.trim());
const TEST_YT = process.env.TEST_RTMP_YT || "";   // test sinks only, unset in prod
const TEST_FB = process.env.TEST_RTMP_FB || "";

let active = 0;
const tokenHits = new Map(); // ip -> [timestamps]

function cors(req, res) {
  const o = req.headers.origin || "";
  if (ALLOWED_ORIGINS.includes(o)) {
    res.setHeader("Access-Control-Allow-Origin", o);
    res.setHeader("Vary", "Origin");
  }
  res.setHeader("Access-Control-Allow-Methods", "GET,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
}
function makeToken(ip) {
  const exp = Date.now() + 10 * 60 * 1000;
  const payload = Buffer.from(JSON.stringify({ exp, ip, n: crypto.randomBytes(8).toString("hex") })).toString("base64url");
  const sig = crypto.createHmac("sha256", SECRET).update(payload).digest("base64url");
  return payload + "." + sig;
}
const usedTokens = new Set();
function checkToken(tok, ip) {
  if (!tok || usedTokens.has(tok)) return false;
  const [payload, sig] = tok.split(".");
  if (!payload || !sig) return false;
  const expect = crypto.createHmac("sha256", SECRET).update(payload).digest("base64url");
  if (sig.length !== expect.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expect))) return false;
  let j; try { j = JSON.parse(Buffer.from(payload, "base64url").toString()); } catch { return false; }
  if (Date.now() > j.exp) return false;
  usedTokens.add(tok);
  if (usedTokens.size > 5000) usedTokens.clear();
  return true;
}

const server = http.createServer((req, res) => {
  cors(req, res);
  if (req.method === "OPTIONS") { res.writeHead(204); return res.end(); }
  if (req.url === "/health" || req.url === "/healthz") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ ok: true, active, max: MAX_SESSIONS }));
  }
  if (req.url === "/token") {
    const ip = req.headers["x-forwarded-for"]?.split(",")[0]?.trim() || req.socket.remoteAddress || "?";
    const now = Date.now();
    const hits = (tokenHits.get(ip) || []).filter(t => now - t < 3600e3);
    if (hits.length >= 20) { res.writeHead(429); return res.end("{}"); }
    hits.push(now); tokenHits.set(ip, hits);
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ token: makeToken(ip) }));
  }
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end("<title>Forjami Live Relay</title><body style='font-family:sans-serif;background:#0b0f14;color:#eee;display:grid;place-items:center;height:100vh;margin:0'><div><h2>🔴 Forjami Live Relay</h2><p>Studio: <a style='color:#ff6b60' href='https://forjami-zahidstack.vercel.app/'>forjami-zahidstack.vercel.app</a></p></div></body>");
});

/* ---- minimal RFC6455 WebSocket ---- */
function acceptKey(key) {
  return crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
}
function sendFrame(sock, opcode, data) {
  const payload = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const len = payload.length;
  let head;
  if (len < 126) { head = Buffer.from([0x80 | opcode, len]); }
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  try { sock.write(Buffer.concat([head, payload])); } catch {}
}

server.on("upgrade", (req, sock) => {
  const url = new URL(req.url, "http://x");
  const origin = req.headers.origin || "";
  const ip = req.headers["x-forwarded-for"]?.split(",")[0]?.trim() || req.socket.remoteAddress || "?";
  if (url.pathname !== "/ws" || !checkToken(url.searchParams.get("token"), ip) ||
      (origin && !ALLOWED_ORIGINS.includes(origin))) {
    sock.write("HTTP/1.1 403 Forbidden\r\n\r\n"); sock.destroy(); return;
  }
  if (active >= MAX_SESSIONS) {
    sock.write("HTTP/1.1 503 Busy\r\n\r\n"); sock.destroy(); return;
  }
  sock.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + acceptKey(req.headers["sec-websocket-key"]) + "\r\n\r\n");
  handleSession(sock);
});

function handleSession(sock) {
  active++;
  let buf = Buffer.alloc(0), frags = [], fragOp = 0;
  let ff = null, started = false, bytes = 0, t0 = Date.now(), dead = false;
  const send = obj => sendFrame(sock, 1, JSON.stringify(obj));
  const killTimer = setTimeout(() => cleanup(), MAX_MS);

  function cleanup() {
    if (dead) return; dead = true;
    clearTimeout(killTimer);
    active--;
    if (ff) { try { ff.stdin.end(); } catch {} setTimeout(() => { try { ff.kill("SIGKILL"); } catch {} }, 3000); ff = null; }
    try { sock.destroy(); } catch {}
  }
  sock.on("close", cleanup);
  sock.on("error", cleanup);

  function startFfmpeg(cfg) {
    const bitrate = Math.min(4500, Math.max(800, +cfg.bitrateKbps || 3500));
    const w = cfg.width === 720 ? 720 : 1280, h = cfg.height === 720 ? 720 : 1280;
    const dests = [];
    const yt = cfg.destinations?.youtube, fb = cfg.destinations?.facebook;
    const keyOk = k => typeof k === "string" && k.length >= 8 && k.length <= 200 && !/[\s/\\]/.test(k);
    if (yt?.enabled && (TEST_YT || keyOk(yt.key)))
      dests.push({ name: "youtube", url: TEST_YT || ("rtmp://a.rtmp.youtube.com/live2/" + yt.key) });
    if (fb?.enabled && (TEST_FB || keyOk(fb.key)))
      dests.push({ name: "facebook", url: TEST_FB || ("rtmps://live-api-s.facebook.com:443/rtmp/" + fb.key) });
    if (!dests.length) { send({ type: "error", message: "bad-key" }); return cleanup(); }
    // Free host has ~0.25 CPU: H.264 from browser = stream-copy (near-zero CPU).
    // VP8 fallback = ultrafast transcode capped at 480p so it can keep realtime.
    const copyMode = cfg.codec === "h264";
    const args = ["-hide_banner", "-loglevel", "error",
      "-fflags", "+genpts", "-i", "pipe:0"];
    if (copyMode) {
      // tee slave header fails with copied H.264; one output per destination instead
      dests.forEach(d => args.push("-map", "0:v", "-map", "0:a",
        "-c:v", "copy", "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2",
        "-f", "flv", d.url));
    } else {
      const tw = Math.min(w, 854), th = Math.min(h, 854);
      args.push(
        "-vf", `scale=${tw}:${th}:force_original_aspect_ratio=decrease,pad=${tw}:${th}:(ow-iw)/2:(oh-ih)/2,fps=30`,
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-profile:v", "high",
        "-b:v", bitrate + "k", "-maxrate", bitrate + "k", "-bufsize", (bitrate * 2) + "k",
        "-pix_fmt", "yuv420p", "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2");
    }
    if (!copyMode) {
      if (dests.length === 1) {
        args.push("-f", "flv", dests[0].url);
      } else {
        args.push("-f", "tee", "-map", "0:v", "-map", "0:a",
          dests.map(d => `[f=flv:onfail=ignore]${d.url}`).join("|"));
      }
    }
    ff = spawn("ffmpeg", args, { stdio: ["pipe", "ignore", "pipe"] });
    let errTail = "";
    ff.stderr.on("data", d => { errTail = (errTail + d.toString()).slice(-500); });
    ff.on("error", () => { send({ type: "error", message: "ffmpeg" }); cleanup(); });
    ff.on("close", code => {
      if (!dead && started) {
        const st = {}; dests.forEach(d => st[d.name] = "error");
        send({ type: "status", youtube: st.youtube || "off", facebook: st.facebook || "off" });
        console.log("ffmpeg closed code=" + code); // never log urls/keys
      }
      cleanup();
    });
    ff.stdin.on("error", () => {});
    started = true;
    const st = { type: "status", youtube: "off", facebook: "off" };
    dests.forEach(d => st[d.name] = "live");
    setTimeout(() => { if (!dead) send(st); }, 1500);
    console.log("live started dests=" + dests.map(d => d.name).join(",") + " bitrate=" + bitrate);
  }

  sock.on("data", chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (true) {
      if (buf.length < 2) return;
      const fin = buf[0] & 0x80, op = buf[0] & 0x0f;
      const masked = buf[1] & 0x80;
      let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (len > 8 * 1024 * 1024) return cleanup();
      const maskOff = off; if (masked) off += 4;
      if (buf.length < off + len) return;
      let payload = buf.subarray(off, off + len);
      if (masked) {
        const mask = buf.subarray(maskOff, maskOff + 4);
        payload = Buffer.from(payload.map((b, i) => b ^ mask[i % 4]));
      }
      buf = buf.subarray(off + len);
      if (op === 8) return cleanup();
      if (op === 9) { sendFrame(sock, 10, payload); continue; }
      if (op === 10) continue;
      if (op === 0) { frags.push(payload); if (!fin) continue; payload = Buffer.concat(frags); frags = []; }
      else if (!fin) { fragOp = op; frags = [payload]; continue; }
      const msgOp = op === 0 ? fragOp : op;
      if (msgOp === 1) {
        let m; try { m = JSON.parse(payload.toString()); } catch { continue; }
        if (m.type === "start" && !started) startFfmpeg(m);
        else if (m.type === "stop") return cleanup();
      } else if (msgOp === 2 && ff && started) {
        bytes += payload.length;
        const elapsed = (Date.now() - t0) / 1000;
        if (elapsed > 10 && bytes / elapsed > 1.2 * 1024 * 1024) return cleanup(); // ~9.6Mbps cap
        if (!ff.stdin.write(payload)) { sock.pause(); ff.stdin.once("drain", () => sock.resume()); }
      }
    }
  });
}

server.listen(PORT, () => console.log("Forjami Live Relay on :" + PORT + " max=" + MAX_SESSIONS));
