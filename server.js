// Forjami Live Relay — zero-dependency WebSocket -> ffmpeg -> RTMP/RTMPS.
// Stream keys: memory only for the session, never logged, never saved.
const http = require("http");
const crypto = require("crypto");
const { spawn } = require("child_process");
const fs=require("fs"),os=require("os"),path=require("path");

const PORT = +(process.env.PORT || 8080);
const SECRET = process.env.RELAY_SECRET || crypto.randomBytes(32).toString("hex");
const MAX_SESSIONS = +(process.env.MAX_SESSIONS || 1);
const MAX_MS = +(process.env.MAX_LIVE_MS || 24 * 3600 * 1000); // 24h safety cap, env-configurable; user stops earlier normally
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS ||
  "https://forjami-zahidstack.vercel.app,https://zahidstack-live.vercel.app,https://zahidstack-studio.vercel.app,https://zahidstack-video-live.vercel.app,https://forjamilive.bbroot.com,http://127.0.0.1:8901,http://localhost:8901")
  .split(",").map(s => s.trim());
const TEST_YT = process.env.TEST_RTMP_YT || "";   // test sinks only, unset in prod
const TEST_FB = process.env.TEST_RTMP_FB || "";
const TEST_BASE = process.env.TEST_RTMP_BASE || ""; // test only: per-destination file sink prefix
const MAX_DESTS = Math.min(10, Math.max(1, +(process.env.MAX_DESTS || 6)));
/* Multi-destination: array [{id,platform,label,key,enabled}] (host + guest
   channels, several YouTube/Facebook at once), legacy {youtube,facebook}
   object still accepted. Cap MAX_DESTS. Keys memory-only, never logged. */
function normalizeDests(input){
  let list=[];
  if(Array.isArray(input)) list=input;
  else if(input&&Array.isArray(input.list)) list=input.list;
  else if(input&&typeof input==="object")
    list=["youtube","facebook"].filter(k=>input[k]).map(k=>({id:k,platform:k,...input[k]}));
  const seen=new Set(), out=[];
  for(const d of list.slice(0,MAX_DESTS)){
    if(!d||d.enabled===false) continue;
    const platform=["youtube","facebook","pipratube"].includes(d.platform)?d.platform:null;
    if(!platform) continue;
    let id=String(d.id||platform).toLowerCase().replace(/[^a-z0-9_-]/g,"").slice(0,32)||platform;
    if(seen.has(id)) id=(id+"-"+out.length).slice(0,32);
    seen.add(id);
    const label=String(d.label||"").replace(/[\u0000-\u001f\u007f]/g,"").trim().slice(0,40);
    out.push({id,platform,label,key:typeof d.key==="string"?d.key.trim():"",server:typeof d.server==="string"?d.server.trim().slice(0,300):""});
  }
  return out;
}
function destUrlFor(d){
  const ok=k=>typeof k==="string"&&k.length>=8&&k.length<=200&&!/[\s/\\]/.test(k);
  if(TEST_BASE) return TEST_BASE+d.id+".flv";
  if(d.platform==="youtube"&&(TEST_YT||ok(d.key)))return TEST_YT||("rtmp://a.rtmp.youtube.com/live2/"+d.key);
  if(d.platform==="facebook"&&(TEST_FB||ok(d.key)))return TEST_FB||("rtmps://live-api-s.facebook.com:443/rtmp/"+d.key);
  if(d.platform==="pipratube"&&ok(d.key)&&/^rtmps?:\/\/[^\s]+$/i.test(d.server||"")){
    const base=d.server.replace(/\/+$/,"");
    return base+"/"+d.key; }
  return null;
}
function resolveDests(input){
  const list=normalizeDests(input);
  const dests=list.map(d=>({...d,name:d.label||d.platform,url:destUrlFor(d)}));
  return dests.every(d=>d.url)?dests:null; // any bad key = reject, never silently drop a channel
}

let active = 0;
const tokenHits = new Map(); // ip -> [timestamps]

function cors(req, res) {
  const o = req.headers.origin || "";
  if (ALLOWED_ORIGINS.includes(o)) {
    res.setHeader("Access-Control-Allow-Origin", o);
    res.setHeader("Vary", "Origin");
  }
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type,X-File-Name");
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


/* ---- Server-side video live: relay pulls own video (Drive/direct link or
   temp upload) and loops to YT/FB; continues if user's net/PC goes off.
   Keys + files: memory/temp only, deleted on stop/end. Auto cap MAX_MS. ---- */
const VL_MAX_UPLOAD=+(process.env.VL_MAX_UPLOAD_MB||100)*1024*1024;
const vlUploads=new Map(), vlSessions=new Map();
function vlCode(){return crypto.randomBytes(4).toString("hex").toUpperCase();}
function vlJson(res,code,obj){res.writeHead(code,{"Content-Type":"application/json"});res.end(JSON.stringify(obj));}
function vlOriginOk(req){const o=req.headers.origin||"";return !o||ALLOWED_ORIGINS.includes(o);}
function vlReadBody(req,cap){return new Promise((resolve,reject)=>{let n=0;const c=[];req.on("data",d=>{n+=d.length;if(n>cap){reject(new Error("too-big"));req.destroy();}else c.push(d);});req.on("end",()=>resolve(Buffer.concat(c)));req.on("error",reject);});}
function vlVideoUrl(raw){
  let u; try{u=new URL(String(raw||""));}catch{return null;}
  if(u.protocol!=="https:")return null;
  const h=u.hostname.toLowerCase();
  if(h==="localhost"||h.endsWith(".local")||/^(127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|169\.254\.|0\.)/.test(h))return null;
  if(h==="drive.google.com"){
    const m=u.pathname.match(/\/file\/d\/([\w-]+)/)||u.search.match(/[?&]id=([\w-]+)/);
    if(!m)return null;
    return "https://drive.google.com/uc?export=download&id="+m[1];
  }
  if(!/\.(mp4|mov|webm|mkv|m4v)(\?|$)/i.test(u.pathname+u.search))return null;
  return u.toString();
}

/* ---- Server-live overlay: breaking ticker + logo drawn by ffmpeg on the
   relay, so keep-live/schedule shows them with the user's PC off.
   Text goes via temp textfiles (no filter escaping), logo via temp file;
   all deleted when the live ends/cancels. Nothing is saved. ---- */
const VL_THEMES={news:{bar:"0x080a12@0.92",label:"0xd90429",accent:"0xef233c",text:"white"},
  podcast:{bar:"0x080a12@0.92",label:"0xb45309",accent:"0xf59e0b",text:"white"},
  minimal:{bar:"0xf8fafc@0.96",label:"0x111827",accent:"0x374151",text:"0x111827"},
  colorful:{bar:"0x7c3aed@0.95",label:"0x111827",accent:"0xf59e0b",text:"white"}};
function vlFont(text){
  const bengali=/[\u0980-\u09ff]/.test(text||"");
  const cands=bengali
    ? ["/usr/share/fonts/truetype/noto/NotoSansBengali-Bold.ttf",
       "/usr/share/fonts/truetype/noto/NotoSerifBengali-Bold.ttf"]
    : [process.env.VL_FONT,"/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf",
       "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
       "/usr/share/fonts/truetype/noto/NotoSansBengali-Bold.ttf"];
  for(const c of cands) if(c&&fs.existsSync(c)) return c;
  return null; // drawtext then uses fontconfig default
}
function vlOverlay(raw,code){
  if(!raw||typeof raw!=="object") return null;
  const files=[]; const out={files};
  const clean=(v,n)=>String(v||"").replace(/[\u0000-\u001f\u007f]/g," ").trim().slice(0,n);
  if(raw.ticker&&clean(raw.ticker.text,300)){
    const t=raw.ticker;
    out.ticker={text:clean(t.text,300),label:clean(t.label,14)||"BREAKING",
      theme:VL_THEMES[t.theme]?t.theme:"news",
      speed:Math.min(220,Math.max(40,+t.speed||100))};
    for(const k of ["text","label"]){
      const f=path.join(os.tmpdir(),"vl-"+code+"-"+k+".txt");
      fs.writeFileSync(f,out.ticker[k],"utf8"); files.push(f); out.ticker[k+"File"]=f;
    }
  }
  if(raw.logo&&typeof raw.logo.dataUrl==="string"){
    const m=raw.logo.dataUrl.match(/^data:image\/(png|jpeg|webp);base64,([A-Za-z0-9+/=]+)$/);
    if(m){
      const buf=Buffer.from(m[2],"base64");
      if(buf.length>100&&buf.length<=400*1024){
        const f=path.join(os.tmpdir(),"vl-"+code+"-logo."+(m[1]==="jpeg"?"jpg":m[1]));
        fs.writeFileSync(f,buf); files.push(f);
        out.logo={file:f,pos:["tl","tr","bl","br"].includes(raw.logo.pos)?raw.logo.pos:"tr",
          size:Math.min(320,Math.max(40,+raw.logo.size||140))};
      }
    }
  }
  if(!out.ticker&&!out.logo){files.forEach(f=>{try{fs.unlinkSync(f);}catch{}});return null;}
  return out;
}
function vlFilter(ov,tw,th){
  const sc=Math.min(tw,th)/720, bh=Math.round(56*sc);
  let chain=`[0:v]scale=${tw}:${th}:force_original_aspect_ratio=decrease,pad=${tw}:${th}:(ow-iw)/2:(oh-ih)/2,fps=25[base]`;
  let cur="base";
  if(ov&&ov.logo){
    const w=Math.round(ov.logo.size*(tw/1280)), m=Math.round(24*(tw/1280));
    const x=ov.logo.pos.includes("l")?m:`main_w-overlay_w-${m}`;
    const yOff=(ov.ticker?bh:0)+m;
    const y=ov.logo.pos.startsWith("t")?m:`main_h-overlay_h-${yOff}`;
    chain+=`;[1:v]scale=${w}:-1[logo];[${cur}][logo]overlay=${x}:${y}[withlogo]`;
    cur="withlogo";
  }
  if(ov&&ov.ticker){
    const t=ov.ticker, thm=VL_THEMES[t.theme];
    const ffT=vlFont(t.text)?`fontfile='${vlFont(t.text)}':`:"";
    const ffL=vlFont(t.label)?`fontfile='${vlFont(t.label)}':`:"";
    const labelW=Math.round(Math.max(150*sc,t.label.length*21*sc+44*sc));
    const speed=Math.round(t.speed*sc);
    chain+=`;[${cur}]drawbox=x=0:y=${th-bh}:w=${tw}:h=${bh}:color=${thm.bar}:t=fill`+
      `,drawtext=${ffT}textfile='${t.textFile}':expansion=none:fontsize=${Math.round(29*sc)}:fontcolor=${thm.text}`+
      `:x='${tw}-mod(t*${speed}\,text_w+${tw-labelW+Math.round(60*sc)})':y=${th-bh}+(${bh}-text_h)/2`+
      `,drawbox=x=0:y=${th-bh}:w=${labelW}:h=${bh}:color=${thm.label}:t=fill`+
      `,drawbox=x=0:y=${th-bh-Math.max(2,Math.round(3*sc))}:w=${tw}:h=${Math.max(2,Math.round(3*sc))}:color=${thm.accent}:t=fill`+
      `,drawtext=${ffL}textfile='${t.labelFile}':expansion=none:fontsize=${Math.round(30*sc)}:fontcolor=white`+
      `:x=(${labelW}-text_w)/2:y=${th-bh}+(${bh}-text_h)/2,format=yuv420p[vout]`;
  } else chain+=`;[${cur}]format=yuv420p[vout]`;
  return chain;
}

async function vlHandle(req,res,url){
  if(!url.pathname.startsWith("/video-live/"))return false;
  if(!vlOriginOk(req)){vlJson(res,403,{error:"origin"});return true;}
  if(url.pathname==="/video-live/upload"&&req.method==="POST"){
    try{
      const body=await vlReadBody(req,VL_MAX_UPLOAD);
      if(body.length<1024)throw new Error("empty");
      const id=vlCode()+vlCode();
      const ext=(path.extname(req.headers["x-file-name"]||"video.mp4").slice(0,6)||".mp4").replace(/[^\w.]/g,"");
      const file=path.join(os.tmpdir(),"vl-"+id+ext);
      fs.writeFileSync(file,body);
      vlUploads.set(id,{file,exp:Date.now()+30*60e3});
      setTimeout(()=>{const u=vlUploads.get(id);if(u&&!u.used){try{fs.unlinkSync(u.file);}catch{}vlUploads.delete(id);}},30*60e3);
      vlJson(res,200,{uploadId:id,sizeMB:Math.round(body.length/1048576*10)/10});
    }catch(e){vlJson(res,e.message==="too-big"?413:400,{error:e.message==="too-big"?"file-too-big":"upload-failed",maxMB:VL_MAX_UPLOAD/1048576});}
    return true;
  }
  if(url.pathname==="/video-live/upload-delete"&&(req.method==="POST"||req.method==="DELETE")){
    let j={};try{j=JSON.parse((await vlReadBody(req,65536)).toString());}catch{}
    const id=String(j.uploadId||url.searchParams.get("uploadId")||"");
    const u=vlUploads.get(id);
    if(u&&!u.used){try{fs.unlinkSync(u.file);}catch{}vlUploads.delete(id);vlJson(res,200,{ok:true,deleted:true});}
    else vlJson(res,200,{ok:true,deleted:false});
    return true;
  }
  if(url.pathname==="/video-live/status"){
    const s=vlSessions.get((url.searchParams.get("code")||"").toUpperCase());
    if(!s){vlJson(res,404,{error:"not-found"});return true;}
    vlJson(res,200,{code:s.code,state:s.state,loop:s.loop,scheduledStart:s.scheduledStart||null,startedAt:s.startedAt||null,endsAt:s.endsAt||null,destinations:s.destNames,overlay:!!s.overlay,elapsedSec:s.startedAt?Math.floor((Date.now()-s.startedAt)/1000):0});
    return true;
  }
  if(url.pathname==="/video-live/stop"&&req.method==="POST"){
    let j={};try{j=JSON.parse((await vlReadBody(req,65536)).toString());}catch{}
    const s=vlSessions.get(String(j.code||"").toUpperCase());
    if(s)s.stop(s.state==="scheduled"?"cancelled":"stopped");
    vlJson(res,200,{ok:true});return true;
  }
  if(url.pathname==="/video-live/start"&&req.method==="POST"){
    let j;try{j=JSON.parse((await vlReadBody(req,1536*1024)).toString());}catch{vlJson(res,400,{error:"bad-json"});return true;}
    const ip=req.headers["x-forwarded-for"]?.split(",")[0]?.trim()||req.socket.remoteAddress||"?";
    if(!checkToken(j.token,ip)){vlJson(res,403,{error:"bad-token"});return true;}
    let input=null,tempFile=null;
    if(j.uploadId&&vlUploads.has(j.uploadId)){const u=vlUploads.get(j.uploadId);u.used=true;input=u.file;tempFile=u.file;vlUploads.delete(j.uploadId);}
    else input=vlVideoUrl(j.url);
    if(!input){vlJson(res,400,{error:"bad-video-link",hint:"Public Google Drive link or direct https MP4 link, or upload a small file."});return true;}
    const dests=resolveDests(j.destinations);
    if(!dests||!dests.length){vlJson(res,400,{error:"bad-key",hint:"Check every destination stream key (max "+MAX_DESTS+" destinations)."});return true;}
    // Schedule: startAt epoch ms (site sends Asia/Dhaka choice converted), optional endAt/durationMin.
    const now=Date.now();
    const startAt=+j.startAt||0;
    if(startAt && startAt<now-60e3){vlJson(res,400,{error:"start-in-past"});return true;}
    if(startAt>now+7*24*3600e3){vlJson(res,400,{error:"start-too-far",hint:"Schedule within 7 days."});return true;}
    let durMs=MAX_MS;
    if(+j.durationMin>0)durMs=Math.min(MAX_MS,+j.durationMin*60e3);
    if(+j.endAt>0&&startAt)durMs=Math.min(MAX_MS,Math.max(60e3,+j.endAt-startAt));
    if(active>=MAX_SESSIONS && !(startAt>now+5e3)){vlJson(res,503,{error:"busy"});return true;}
    const code=vlCode();
    const overlay=vlOverlay(j.overlay,code);
    const sess={code,state:"scheduled",loop:!!j.loop,overlay:!!overlay,scheduledStart:startAt>now?startAt:now,
      startedAt:null,endsAt:null,destNames:dests.map(d=>d.name)};
    // Keys live only inside dests URLs in server memory until live ends/cancelled, then erased.
    let cfg={input,tempFile,dests,bitrate:Math.min(4500,Math.max(800,+j.bitrateKbps||2500)),
             portrait:j.format==="9:16",loop:!!j.loop,durMs,overlay};
    sess.stop=(why)=>{
      if(sess.state!=="live"&&sess.state!=="scheduled")return;
      const wasLive=sess.state==="live"; sess.state=why;
      clearTimeout(sess.timer); clearTimeout(sess.schedTimer);
      if(wasLive)active--;
      if(sess.ff)try{sess.ff.kill("SIGKILL");}catch{}
      if(cfg&&cfg.tempFile)try{fs.unlinkSync(cfg.tempFile);}catch{}
      if(cfg&&cfg.overlay)cfg.overlay.files.forEach(f=>{try{fs.unlinkSync(f);}catch{}});
      cfg=null; // erase keys/input refs
      setTimeout(()=>vlSessions.delete(code),10*60e3);
    };
    const launch=()=>{
      if(sess.state!=="scheduled"||!cfg)return;
      if(active>=MAX_SESSIONS){sess.state="error-busy";cfg=null;return;}
      const {input,tempFile,dests,bitrate,portrait,durMs,overlay}=cfg;
      const tw=portrait?720:1280,th=portrait?1280:720;
      const args=["-hide_banner","-loglevel","error"];
      if(cfg.loop)args.push("-stream_loop","-1");
      args.push("-re","-i",input);
      if(overlay&&overlay.logo)args.push("-loop","1","-framerate","25","-i",overlay.logo.file);
      args.push(
        "-filter_complex",vlFilter(overlay,tw,th),
        "-map","[vout]","-map","0:a?",
        "-af","aresample=async=1:first_pts=0",
        "-c:v","libx264","-preset","ultrafast","-tune","zerolatency","-profile:v","high","-level","4.0",
        "-b:v",bitrate+"k","-minrate",bitrate+"k","-maxrate",bitrate+"k","-bufsize",bitrate+"k",
        "-x264-params","nal-hrd=cbr:force-cfr=1","-g","50","-keyint_min","50","-sc_threshold","0",
        "-c:a","aac","-b:a","128k","-ar","44100","-ac","2",
        "-max_muxing_queue_size","2048","-flush_packets","1","-max_delay","0","-muxdelay","0","-muxpreload","0");
      if(!cfg.loop&&overlay&&overlay.logo)args.push("-shortest");
      if(dests.length===1)args.push("-flvflags","no_duration_filesize","-f","flv",dests[0].url);
      else args.push("-f","tee",dests.map(d=>`[f=flv:flvflags=no_duration_filesize:onfail=ignore]${d.url}`).join("|"));
      const ff=spawn("ffmpeg",args,{stdio:["ignore","ignore","pipe"]});
      ff.stderr.on("data",()=>{});
      sess.ff=ff; active++;
      sess.state="live"; sess.startedAt=Date.now(); sess.endsAt=sess.startedAt+durMs;
      sess.timer=setTimeout(()=>sess.stop("auto-stopped-cap"),durMs);
      ff.on("close",()=>sess.stop(sess.loop?"error":"ended"));
      ff.on("error",()=>sess.stop("error"));
      console.log("video-live started dests="+dests.length+" loop="+sess.loop); // never log url/keys/labels
    };
    vlSessions.set(code,sess);
    if(startAt>now+5e3){
      sess.schedTimer=setTimeout(launch,startAt-now);
      console.log("video-live scheduled dests="+dests.length); // never log url/keys/labels
      vlJson(res,200,{code,state:"scheduled",scheduledStart:startAt,endsAt:startAt+durMs,maxHours:MAX_MS/3600e3,
        overlay:!!overlay,warning:"Keys held in server memory until start; server restart loses this schedule."});
    }else{
      launch();
      if(sess.state!=="live"){vlJson(res,503,{error:"busy"});return true;}
      vlJson(res,200,{code,state:"live",endsAt:sess.endsAt,maxHours:MAX_MS/3600e3,overlay:!!overlay});
    }
    return true;
  }
  vlJson(res,404,{error:"not-found"});return true;
}

const server = http.createServer(async (req, res) => {
  cors(req, res);
  if (req.method === "OPTIONS") { res.writeHead(204); return res.end(); }
  if (await vlHandle(req,res,new URL(req.url,"http://x"))) return;
  if (req.url === "/health" || req.url === "/healthz") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ ok: true, active, max: MAX_SESSIONS, maxHours: MAX_MS/3600e3, maxDests: MAX_DESTS, overlay: true }));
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
  /* Input pacer: browser chunks can arrive in bursts; feed ffmpeg at a
     steady token-bucket rate so RTMP ingest never starves between bursts. */
  let paceQ = [], paceBytes = 0, paceRate = 0, paceTokens = 0,
      paceLast = Date.now(), paceTimer = null, stdinBlocked = false;
  /* Mid-live destination add: extra ffmpeg per added destination, fed
     the cached init chunk + live slices. Main destinations use tee. */
  let firstChunk = null, sessCfg = null;
  const extraFfs = new Map();
  const destState = {}; // id -> state; legacy youtube/facebook = first of each platform
  let liveDestIds = new Set();
  function sendStatus() {
    const first = pl => { const d=[...liveDestIds].find(id=>destPlatform[id]===pl);
      return d?destState[d]:"off"; };
    send({ type: "status", destinations: {...destState},
           youtube: first("youtube"), facebook: first("facebook"), pipratube: first("pipratube") });
  }
  const destPlatform = {};
  function drainPace() {
    if (!ff || !paceRate) return;
    const now = Date.now();
    paceTokens = Math.min(paceRate * 0.35, paceTokens + (now - paceLast) / 1000 * paceRate);
    paceLast = now;
    while (paceQ.length && paceTokens > 0 && !stdinBlocked) {
      const head = paceQ[0];
      const n = Math.min(head.length, Math.floor(paceTokens));
      if (n <= 0) break;
      const slice = head.subarray(0, n);
      paceQ[0] = head.subarray(n);
      if (!paceQ[0].length) paceQ.shift();
      paceBytes -= n; paceTokens -= n;
      for (const x of extraFfs.values()) { try { x.stdin.write(slice); } catch {} }
      if (!ff.stdin.write(slice)) {
        stdinBlocked = true;
        ff.stdin.once("drain", () => { stdinBlocked = false; drainPace(); });
      }
    }
    if (paceBytes < 1024 * 1024) { try { sock.resume(); } catch {} }
  }

  function cleanup() {
    if (dead) return; dead = true;
    clearTimeout(killTimer);
    if (paceTimer) clearInterval(paceTimer);
    active--;
    for (const x of extraFfs.values()) { try { x.stdin.end(); } catch {} setTimeout(() => { try { x.kill("SIGKILL"); } catch {} }, 3000); }
    extraFfs.clear();
    if (ff) { try { ff.stdin.end(); } catch {} setTimeout(() => { try { ff.kill("SIGKILL"); } catch {} }, 3000); ff = null; }
    try { sock.destroy(); } catch {}
  }
  sock.on("close", cleanup);
  sock.on("error", cleanup);

  function startFfmpeg(cfg) {
    const bitrate = Math.min(4500, Math.max(800, +cfg.bitrateKbps || 3500));
    const w = cfg.width === 720 ? 720 : 1280, h = cfg.height === 720 ? 720 : 1280;
    const dests = resolveDests(cfg.destinations);
    if (!dests || !dests.length) { send({ type: "error", message: "bad-key" }); return cleanup(); }
    dests.forEach(d => { liveDestIds.add(d.id); destPlatform[d.id] = d.platform; });
    // Stability fix (2026-12-30 real YouTube test: "not receiving enough
    // video", health Poor): stream-copy forwarded the browser's bursty
    // VBR chunks straight to YouTube. Now transcode once to strict CBR
    // 720p25, 2s GOP, 1s VBV — steady ingest YouTube accepts. Railway
    // trial has ~1 vCPU; ultrafast 720p25 fits. RELAY_COPY=1 reverts.
    const copyMode = process.env.RELAY_COPY === "1" && cfg.codec === "h264";
    const portrait = (cfg.height || 0) > (cfg.width || 0);
    const tw = portrait ? 720 : 1280, th = portrait ? 1280 : 720;
    const args = ["-hide_banner", "-loglevel", "error",
      "-fflags", "+genpts+discardcorrupt", "-i", "pipe:0"];
    if (copyMode) {
      // tee slave header fails with copied H.264; one output per destination instead
      dests.forEach(d => args.push("-map", "0:v", "-map", "0:a",
        "-c:v", "copy", "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2",
        "-max_muxing_queue_size", "2048", "-flvflags", "no_duration_filesize",
        "-flush_packets", "1", "-f", "flv", d.url));
    } else {
      args.push(
        "-map", "0:v", "-map", "0:a?",
        "-vf", `scale=${tw}:${th}:force_original_aspect_ratio=decrease,pad=${tw}:${th}:(ow-iw)/2:(oh-ih)/2,fps=25,format=yuv420p`,
        "-af", "aresample=async=1:first_pts=0",
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
        "-profile:v", "high", "-level", "4.0",
        "-b:v", bitrate + "k", "-minrate", bitrate + "k",
        "-maxrate", bitrate + "k", "-bufsize", bitrate + "k",
        "-x264-params", "nal-hrd=cbr:force-cfr=1",
        "-g", "50", "-keyint_min", "50", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2",
        "-max_muxing_queue_size", "2048", "-flush_packets", "1",
        "-max_delay", "0", "-muxdelay", "0", "-muxpreload", "0");
      if (dests.length === 1) {
        args.push("-flvflags", "no_duration_filesize", "-f", "flv", dests[0].url);
      } else {
        args.push("-f", "tee",
          dests.map(d => `[f=flv:flvflags=no_duration_filesize:onfail=ignore]${d.url}`).join("|"));
      }
    }
    sessCfg = { bitrate, copyMode, tw, th };
    dests.forEach(d => destState[d.id] = "live");
    ff = spawn("ffmpeg", args, { stdio: ["pipe", "ignore", "pipe"] });
    let errTail = "";
    ff.stderr.on("data", d => { errTail = (errTail + d.toString()).slice(-500); });
    ff.on("error", () => { send({ type: "error", message: "ffmpeg" }); cleanup(); });
    ff.on("close", code => {
      if (!dead && started) {
        dests.forEach(d => destState[d.id] = "error"); sendStatus();
        console.log("ffmpeg closed code=" + code); // never log urls/keys
      }
      cleanup();
    });
    ff.stdin.on("error", () => {});
    paceRate = (bitrate + 300) * 1000 / 8 * 1.15; // bytes/sec incl audio+overhead
    paceTokens = paceRate * 0.2;
    paceLast = Date.now();
    paceTimer = setInterval(drainPace, 20);
    started = true;
    setTimeout(() => { if (!dead) sendStatus(); }, 500);
    console.log("live started dests=" + dests.length + " bitrate=" + bitrate); // never log keys/labels
  }

  function addDest(dest) {
    const [d] = normalizeDests([dest]);
    if (!d) return;
    const name = d.id;
    if (!started || !sessCfg || extraFfs.has(name) || destState[name] === "live") return;
    if (liveDestIds.size >= MAX_DESTS) { destState[name] = "error"; sendStatus(); return; }
    const url = destUrlFor(d);
    if (!url) { destState[name] = "error"; sendStatus(); return; }
    const { bitrate, copyMode, tw, th } = sessCfg;
    const args = ["-hide_banner", "-loglevel", "error",
      "-fflags", "+genpts+discardcorrupt", "-i", "pipe:0"];
    if (copyMode) {
      args.push("-map", "0:v", "-map", "0:a", "-c:v", "copy",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2");
    } else {
      args.push("-map", "0:v", "-map", "0:a?",
        "-vf", `scale=${tw}:${th}:force_original_aspect_ratio=decrease,pad=${tw}:${th}:(ow-iw)/2:(oh-ih)/2,fps=25,format=yuv420p`,
        "-af", "aresample=async=1:first_pts=0",
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
        "-profile:v", "high", "-level", "4.0",
        "-b:v", bitrate + "k", "-minrate", bitrate + "k",
        "-maxrate", bitrate + "k", "-bufsize", bitrate + "k",
        "-x264-params", "nal-hrd=cbr:force-cfr=1",
        "-g", "50", "-keyint_min", "50", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100", "-ac", "2");
    }
    args.push("-max_muxing_queue_size", "2048", "-flush_packets", "1",
      "-max_delay", "0", "-muxdelay", "0", "-muxpreload", "0",
      "-flvflags", "no_duration_filesize", "-f", "flv", url);
    const x = spawn("ffmpeg", args, { stdio: ["pipe", "ignore", "pipe"] });
    x.stderr.on("data", () => {});
    x.stdin.on("error", () => {});
    x.on("close", () => {
      if (extraFfs.get(name) === x) {
        extraFfs.delete(name);
        if (!dead) { destState[name] = "error"; sendStatus(); }
      }
    });
    extraFfs.set(name, x); liveDestIds.add(name); destPlatform[name] = d.platform;
    if (firstChunk) { try { x.stdin.write(firstChunk); } catch {} }
    destState[name] = "live";
    setTimeout(() => { if (!dead) sendStatus(); }, 500);
    console.log("live dest added platform=" + d.platform); // never log url/key/label
  }
  function removeDest(name) {
    const x = extraFfs.get(name);
    if (!x) return;
    extraFfs.delete(name); liveDestIds.delete(name);
    try { x.stdin.end(); } catch {}
    setTimeout(() => { try { x.kill("SIGKILL"); } catch {} }, 2000);
    destState[name] = "off";
    sendStatus();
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
        else if (m.type === "addDest") addDest(m.dest || { id: m.destination, platform: m.destination, key: m.key });
        else if (m.type === "removeDest") removeDest(m.id || m.destination);
        else if (m.type === "stop") return cleanup();
      } else if (msgOp === 2 && ff && started) {
        bytes += payload.length;
        const elapsed = (Date.now() - t0) / 1000;
        if (elapsed > 10 && bytes / elapsed > 1.2 * 1024 * 1024) return cleanup(); // ~9.6Mbps cap
        if (!firstChunk) firstChunk = Buffer.from(payload);
        paceQ.push(payload); paceBytes += payload.length;
        if (paceBytes > 6 * 1024 * 1024) { try { sock.pause(); } catch {} }
        drainPace();
      }
    }
  });
}

server.listen(PORT, () => console.log("Forjami Live Relay on :" + PORT + " max=" + MAX_SESSIONS));
