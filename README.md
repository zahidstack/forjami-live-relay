# Forjami Live Relay
Cloud relay for [Forjami Live Studio](https://forjami-zahidstack.vercel.app/):
browser program stream (WSS) -> ffmpeg -> YouTube RTMP + Facebook RTMPS.
Browser sends H.264 MP4 chunks; relay stream-copies video (near-zero CPU,
fits free 0.25 CPU hosts) and re-encodes audio to AAC. VP8 fallback
transcodes ultrafast at <=854px. Stream keys exist only in relay memory
for the live session; never logged or saved. Max 1 live session.

## Host: Back4app Containers (free, no card)
Free plan (verified 2026-12-30, back4app.com/pricing/container-as-a-service):
0.25 CPU, 256 MB RAM, 100 GB transfer/mo, custom Docker, USA region,
no credit card required. At 2500 kbps + audio, one destination uses
~1.2 GB/hour outbound, both ~2.4 GB/hour -> ~40 live-hours/month dual,
~80 hours single. Inbound browser stream also counts toward transfer
if metered both ways; worst case halve those hours.

Deploy:
1. Public GitHub repo with these files at repo root
   (server.js, Dockerfile, README.md, render.yaml optional).
2. containers.back4app.com -> sign up/login with GitHub (no card).
3. New App -> Containers as a Service -> Import GitHub Repo ->
   authorize Back4App Containers app (only select repositories ->
   this repo) -> select repo, branch main, Dockerfile detected.
4. Plan: Free. Port 8080. Health check path: /healthz
   Env: PORT=8080, MAX_SESSIONS=1 (RELAY_SECRET optional, random if unset).
5. Deploy, wait for URL, verify GET <url>/healthz -> {"ok":true,...}
6. Test studio with ?liveRelay=<url> first; if LIVE works, set RELAY
   constant in ../app2.js to the URL and redeploy the site on Vercel.

## Fallback: Render free (render.yaml in this folder)
Free: 0.1 CPU / 512 MB, 750 instance-hours, spins down after 15 min
idle (~1 min wake; studio health check wakes it), only 5 GB outbound
bandwidth/mo on Hobby = ~2 dual-destination live-hours/month, then
suspended without a card. Emergency fallback only.
