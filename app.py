#!/usr/bin/env python3
"""
Crawl the unauthenticated plan_leads endpoint, write users.json,
serve a homepage with a download button, and keep a free-tier instance awake.

Env:
  PORT                port to bind (Render injects this)
  RENDER_EXTERNAL_URL public URL, used for the keep-alive ping (injected by Render)
  PING_SECONDS        keep-alive interval, default 240 (< the 15-min spin-down)
  SELF_PING           "1" = run the keep-alive loop
  DATA_DIR            writable dir for state + output (default ".")
  AUTOSTART           "1" = begin/resume crawl on boot
  PAGE_SIZE, CONC, GAP_MS, DEDUPE, MAX_PAGES, API_BASE, ENDPOINT

Free-tier note: the filesystem is ephemeral. A restart, deploy, or spin-down
wipes users.ndjson — download the file before you redeploy.
Python 3.8+. Standard library only.
"""

import json
import os
import shutil
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.environ.get("API_BASE", "https://prod-api.nnlone.com")
ENDPOINT = os.environ.get("ENDPOINT", "/payment/admin/plan_leads_new/")
ARRAY_KEYS = ("results", "data", "leads", "records", "items", "plan_leads", "result", "rows")
KEY_FIELDS = ("id", "pk", "mobile", "email")
UA = "Mozilla/5.0 (nnl-dump; +python-urllib)"

HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8000"))
DATA_DIR = os.environ.get("DATA_DIR", ".")
AUTOSTART = os.environ.get("AUTOSTART", "1") == "1"
SELF_PING = os.environ.get("SELF_PING", "1") == "1"
PING_SECONDS = max(60, int(os.environ.get("PING_SECONDS", "240")))
PAGE_SIZE = int(os.environ.get("PAGE_SIZE", "200"))
CONC = int(os.environ.get("CONC", "6"))
GAP = int(os.environ.get("GAP_MS", "25")) / 1000.0
DEDUPE = os.environ.get("DEDUPE", "1") == "1"
MAX_PAGES = int(os.environ.get("MAX_PAGES", "0"))

os.makedirs(DATA_DIR, exist_ok=True)
NDJSON = os.path.join(DATA_DIR, "users.ndjson")
OUTFILE = os.path.join(DATA_DIR, "users.json")
STATE = os.path.join(DATA_DIR, ".nnl_state.json")
MANIFEST = os.path.join(DATA_DIR, "manifest.json")

BOOT_TS = time.time()
LOCK = threading.Lock()
BOOT_LOCK = threading.Lock()
S = {
    "done": 0, "pages": 0, "failed": [], "total": None, "seen": set(),
    "started": 0.0, "finished": False, "phase": "idle", "error": None,
    "next_page": 1, "stop": False, "last_ping": 0.0, "pings": 0, "ping_fail": 0,
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ─────────────────────────── fetching ───────────────────────────
def _get(url, timeout=60):
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status == 404:
            return []
        return json.loads(resp.read().decode("utf-8", "replace"))


def fetch_page(page, size):
    """List of records, [] on empty, None when every retry failed."""
    url = f"{BASE}{ENDPOINT}?page={page}&page_size={size}"
    for attempt in range(4):
        if S["stop"]:
            return None
        try:
            payload = _get(url)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return []
            time.sleep(0.4 * (attempt + 1))
            continue
        except Exception:
            time.sleep(0.4 * (attempt + 1))
            continue
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            if S["total"] is None:
                for k in ("total_count", "count", "total", "total_records"):
                    if isinstance(payload.get(k), int):
                        S["total"] = payload[k]
                        break
            for k in ARRAY_KEYS:
                if isinstance(payload.get(k), list):
                    return payload[k]
            for v in payload.values():
                if isinstance(v, list):
                    return v
            return []
    return None


def key_of(rec):
    for f in KEY_FIELDS:
        val = rec.get(f)
        if val not in (None, "", 0):
            return f"{f}:{val}"
    return "h:" + str(hash(json.dumps(rec, sort_keys=True)))


# ─────────────────────────── state ───────────────────────────
def save_state():
    with LOCK:
        snap = {
            "next_page": S["next_page"], "done": S["done"], "pages": S["pages"],
            "failed": S["failed"][-2000:], "total": S["total"],
            "finished": S["finished"], "ts": time.time(),
        }
    tmp = STATE + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(snap, fh)
    os.replace(tmp, STATE)


def load_state():
    if not os.path.exists(STATE):
        return
    try:
        with open(STATE) as fh:
            snap = json.load(fh)
    except Exception:
        return
    S["next_page"] = snap.get("next_page", 1)
    S["pages"] = snap.get("pages", 0)
    S["failed"] = snap.get("failed", [])
    S["total"] = snap.get("total")
    S["finished"] = bool(snap.get("finished"))
    if os.path.exists(NDJSON):
        with open(NDJSON, "rb") as fh:
            for line in fh:
                try:
                    S["seen"].add(key_of(json.loads(line)))
                except Exception:
                    pass
        S["done"] = len(S["seen"])
    if S["next_page"] > 1:
        log(f"[resume] page {S['next_page']}, {S['done']} records on disk")


# ─────────────────────────── crawl ───────────────────────────
def crawl(size, conc, max_pages, gap, dedupe):
    S["phase"] = "probing"
    S["stop"] = False
    probe = fetch_page(1, 1)
    if probe is None or not probe:
        S["phase"] = "error"
        S["error"] = "probe returned nothing — endpoint changed or egress blocked"
        log("[fatal] " + S["error"])
        return
    total = S["total"]
    last_page = max_pages + S["next_page"] - 1 if max_pages else (
        -(-total // size) if total else 10 ** 9)
    log(f"[probe] total={total} size={size} start={S['next_page']}")

    S["phase"] = "running"
    S["started"] = S["started"] or time.time()
    fh = open(NDJSON, "ab")
    write_lock = threading.Lock()
    page_lock = threading.Lock()
    counter = {"n": 0}

    def worker():
        while not S["stop"]:
            with page_lock:
                page = S["next_page"]
                if page > last_page:
                    return
                S["next_page"] = page + 1
            records = fetch_page(page, size)
            if records is None:
                with LOCK:
                    S["failed"].append(page)
                continue
            buf = []
            with LOCK:
                for rec in records:
                    if not isinstance(rec, dict):
                        continue
                    if dedupe:
                        k = key_of(rec)
                        if k in S["seen"]:
                            continue
                        S["seen"].add(k)
                    buf.append(rec)
                if buf:
                    S["done"] += len(buf)
                S["pages"] += 1
            if buf:
                blob = b"".join(json.dumps(r, ensure_ascii=False).encode() + b"\n" for r in buf)
                with write_lock:
                    fh.write(blob)
                    fh.flush()
            with LOCK:
                counter["n"] += 1
                due = counter["n"] >= 15
                if due:
                    counter["n"] = 0
            if due:
                save_state()
            if gap:
                time.sleep(gap)

    try:
        with ThreadPoolExecutor(max_workers=conc) as pool:
            for fut in [pool.submit(worker) for _ in range(conc)]:
                fut.result()
    finally:
        fh.close()

    if S["stop"]:
        S["phase"] = "paused"
        log("[paused] restart or press resume")
        return

    if S["failed"]:
        S["phase"] = "retrying"
        still = []
        for page in list(S["failed"]):
            records = fetch_page(page, size)
            if records is None:
                still.append(page)
                continue
            with LOCK:
                fresh = [r for r in records if isinstance(r, dict)
                         and (not dedupe or key_of(r) not in S["seen"])]
                for r in fresh:
                    S["seen"].add(key_of(r))
                S["done"] += len(fresh)
            if fresh:
                with open(NDJSON, "ab") as f2:
                    for r in fresh:
                        f2.write(json.dumps(r, ensure_ascii=False).encode() + b"\n")
            time.sleep(0.2)
        S["failed"] = still

    S["phase"] = "finalizing"
    finalize()
    S["finished"] = True
    S["phase"] = "done"
    save_state()
    with open(MANIFEST, "w") as fh2:
        json.dump({
            "endpoint": ENDPOINT, "records": S["done"], "pages": S["pages"],
            "failed_pages": S["failed"], "total_reported": S["total"],
            "page_size": size, "finished_at": time.time(),
        }, fh2, indent=2)
    log(f"[done] {S['done']} records -> {OUTFILE}")


def finalize():
    tmp = OUTFILE + ".tmp"
    with open(NDJSON, "rb") as src, open(tmp, "wb") as dst:
        dst.write(b"[\n")
        first = True
        for line in src:
            line = line.strip()
            if not line:
                continue
            if not first:
                dst.write(b",\n")
            dst.write(line)
            first = False
        dst.write(b"\n]\n")
    os.replace(tmp, OUTFILE)


def start_crawl():
    with BOOT_LOCK:
        if S["phase"] in ("probing", "running", "retrying", "finalizing"):
            return False
        threading.Thread(
            target=lambda: _guard(crawl, PAGE_SIZE, CONC, MAX_PAGES, GAP, DEDUPE),
            daemon=True,
        ).start()
        return True


def _guard(fn, *a):
    try:
        fn(*a)
    except Exception as exc:
        S["phase"] = "error"
        S["error"] = f"{type(exc).__name__}: {exc}"
        log("[error] " + S["error"])


# ─────────────────────────── keep-alive ───────────────────────────
def self_ping_loop():
    url = (os.environ.get("RENDER_EXTERNAL_URL") or "").rstrip("/")
    if url:
        target = url + "/health"
        log(f"[ping] every {PING_SECONDS}s -> {target}")
    else:
        target = f"http://127.0.0.1:{PORT}/health"
        log(f"[ping] RENDER_EXTERNAL_URL unset — pinging localhost, "
            f"which does NOT reset the spin-down timer")
    while True:
        try:
            urllib.request.urlopen(target, timeout=25).read()
            with LOCK:
                S["last_ping"] = time.time()
                S["pings"] += 1
        except Exception as exc:
            with LOCK:
                S["ping_fail"] += 1
            log(f"[ping] fail: {exc}")
        time.sleep(PING_SECONDS)


# ─────────────────────────── homepage ───────────────────────────
PAGE = """<!doctype html>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NNL user dump</title>
<style>
:root{--bg:#0b0f14;--p:#111823;--l:#1e2a3a;--t:#d7e3f0;--d:#7d8ea3;--g:#9ae600;--r:#ff4d5e}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--t);font:13px ui-monospace,Menlo,Consolas,monospace;padding:24px;max-width:820px}
h1{font-size:15px;color:var(--g);margin:0 0 4px}
p{color:var(--d);line-height:1.6}
.card{background:var(--p);border:1px solid var(--l);border-radius:6px;padding:14px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(118px,1fr));gap:8px}
.st{background:#080d13;border:1px solid var(--l);border-radius:4px;padding:8px 10px}
.st b{display:block;font-size:19px;color:var(--g);font-variant-numeric:tabular-nums}
.st span{font-size:9.5px;color:var(--d);text-transform:uppercase}
.st.e b{color:var(--r)} .st.w b{color:#ffb020}
.bar{height:9px;background:#080d13;border:1px solid var(--l);border-radius:5px;overflow:hidden;margin-top:12px}
.bar i{display:block;height:100%;width:0;background:linear-gradient(90deg,#3f5c12,#9ae600);transition:width .3s}
.dl{display:inline-block;margin-top:12px;padding:11px 20px;border:1px solid #3f5c12;background:#1b2b0d;color:var(--g);border-radius:5px;text-decoration:none;font-weight:700}
.dl.off{opacity:.45;pointer-events:none}
button{background:#16202c;border:1px solid var(--l);color:var(--t);font:inherit;padding:7px 12px;border-radius:4px;cursor:pointer;margin:0 4px 4px 0}
button:hover{border-color:#38d0ff}
button.k{background:#2a1114;border-color:#4a1620;color:var(--r)}
code{background:#080d13;border:1px solid var(--l);padding:1px 4px;border-radius:3px;color:#38d0ff}
</style>
<h1>NNL · unauthenticated user dump</h1>
<p>Bug 1 — <code>GET __ENDPOINT__</code> · free tier: <b>ephemeral disk, download before redeploy</b></p>

<div class="card">
  <div class="grid">
    <div class="st"><b id="rec">0</b><span>records</span></div>
    <div class="st"><b id="pgs">0</b><span>pages</span></div>
    <div class="st"><b id="tot">–</b><span>server total</span></div>
    <div class="st"><b id="rate">0</b><span>rec/sec</span></div>
    <div class="st w"><b id="eta">–</b><span>eta</span></div>
    <div class="st e"><b id="fail">0</b><span>failed</span></div>
  </div>
  <div class="bar"><i id="pi"></i></div>
  <p id="phase" style="margin:12px 0 0">loading…</p>
  <a class="dl off" id="dl" href="/users.json" download="users.json">⬇ download users.json</a>
</div>

<div class="card">
  <div class="grid">
    <div class="st"><b id="up">0s</b><span>uptime</span></div>
    <div class="st"><b id="pn">0</b><span>pings</span></div>
    <div class="st"><b id="pa">–</b><span>last ping</span></div>
    <div class="st e"><b id="pf">0</b><span>ping fails</span></div>
  </div>
  <p id="wake" style="margin:10px 0 0"></p>
  <button id="go">▶ resume crawl</button>
  <button id="rtry">↻ retry failed pages</button>
  <button onclick="location.href='/manifest.json'">manifest</button>
  <button onclick="location.href='/health'">health</button>
  <button class="k" id="reset">✕ wipe &amp; restart</button>
</div>

<script>
const f=n=>n.toLocaleString();
const $=i=>document.getElementById(i);
async function tick(){
  try{
    const s=await (await fetch('/status')).json();
    $('rec').textContent=f(s.done); $('pgs').textContent=f(s.pages);
    $('tot').textContent=s.total==null?'–':f(s.total);
    $('rate').textContent=s.rate.toFixed(0); $('fail').textContent=f(s.failed);
    $('eta').textContent=s.eta; $('pi').style.width=Math.min(100,s.pct)+'%';
    $('phase').textContent=s.phase+(s.error?' · '+s.error:'');
    $('dl').className='dl'+(s.done?'':' off');
    $('up').textContent=Math.floor(s.uptime)+'s'; $('pn').textContent=f(s.pings);
    $('pf').textContent=f(s.ping_fail);
    $('pa').textContent=s.last_ping?Math.floor(s.last_ping)+'s ago':'–';
    $('wake').textContent = s.keepalive
      ? 'keep-alive active · pinging every '+s.ping_seconds+'s'
      : 'keep-alive OFF — will spin down after 15 min idle';
  }catch(e){ $('phase').textContent='server unreachable'; }
  setTimeout(tick,1500);
}
tick();
$('go').onclick=()=>fetch('/start',{method:'POST'});
$('rtry').onclick=()=>fetch('/retry',{method:'POST'});
$('reset').onclick=()=>{ if(confirm('Delete all crawled data and start over?')) fetch('/reset',{method:'POST'}); };
</script>
"""


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="text/html; charset=utf-8"):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split("?")[0]

        if path == "/health":
            with LOCK:
                u = int(time.time() - BOOT_TS)
                phase, err, done = S["phase"], S["error"], S["done"]
            return self._send(200, json.dumps({
                "ok": True, "uptime": u, "phase": phase, "records": done, "error": err,
            }), "application/json")

        if path in ("/", "/index.html"):
            return self._send(200, PAGE.replace("__ENDPOINT__", ENDPOINT))

        if path == "/status":
            with LOCK:
                done, pages, total, failed = S["done"], S["pages"], S["total"], len(S["failed"])
                phase, error = S["phase"], S["error"]
                pings, ping_fail, last_ping = S["pings"], S["ping_fail"], S["last_ping"]
                elapsed = max(0.5, time.time() - S["started"]) if S["started"] else 0.5
            rate = done / elapsed if done else 0.0
            eta = "–"
            if total and rate:
                left = (total - done) / rate
                eta = f"{left/3600:.1f}h" if left > 3600 else f"{left/60:.0f}m" if left > 60 else f"{left:.0f}s"
            return self._send(200, json.dumps({
                "done": done, "pages": pages, "total": total, "failed": failed,
                "rate": rate, "eta": eta, "phase": phase, "error": error,
                "pct": (done / total * 100) if total else 0,
                "uptime": int(time.time() - BOOT_TS),
                "pings": pings, "ping_fail": ping_fail,
                "last_ping": int(time.time() - last_ping) if last_ping else 0,
                "keepalive": SELF_PING, "ping_seconds": PING_SECONDS,
            }), "application/json")

        if path == "/manifest.json":
            if os.path.exists(MANIFEST):
                return self._send(200, open(MANIFEST, "rb").read(), "application/json")
            with LOCK:
                snap = {"records": S["done"], "pages": S["pages"], "failed_pages": S["failed"]}
            return self._send(200, json.dumps(snap, indent=2), "application/json")

        if path == "/users.json":
            if not os.path.exists(OUTFILE):
                return self._send(404, "not built yet", "text/plain")
            size = os.path.getsize(OUTFILE)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition", 'attachment; filename="users.json"')
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            with open(OUTFILE, "rb") as fh:
                shutil.copyfileobj(fh, self.wfile, 1 << 20)
            return

        self._send(404, "not found", "text/plain")

    def do_POST(self):
        path = self.path.split("?")[0]
        if path == "/start":
            return self._send(200, json.dumps({"started": start_crawl()}), "application/json")
        if path == "/retry":
            threading.Thread(target=retry_failed, daemon=True).start()
            return self._send(200, json.dumps({"ok": True}), "application/json")
        if path == "/reset":
            S["stop"] = True
            threading.Thread(target=_reset, daemon=True).start()
            return self._send(200, json.dumps({"ok": True}), "application/json")
        self._send(404, "not found", "text/plain")


def retry_failed():
    if not S["failed"]:
        return
    pages = list(S["failed"])
    S["failed"] = []
    recovered = 0
    for page in pages:
        records = fetch_page(page, PAGE_SIZE)
        if records is None:
            S["failed"].append(page)
            continue
        with LOCK:
            fresh = [r for r in records if isinstance(r, dict) and key_of(r) not in S["seen"]]
            for r in fresh:
                S["seen"].add(key_of(r))
            S["done"] += len(fresh)
        if fresh:
            recovered += len(fresh)
            with open(NDJSON, "ab") as fh:
                for r in fresh:
                    fh.write(json.dumps(r, ensure_ascii=False).encode() + b"\n")
    if os.path.exists(NDJSON):
        finalize()
    save_state()
    log(f"[retry] recovered {recovered}, {len(S['failed'])} still failing")


def _reset():
    S["stop"] = True
    time.sleep(1.5)
    for p in (STATE, NDJSON, OUTFILE, MANIFEST, OUTFILE + ".tmp", STATE + ".tmp"):
        if os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass
    with LOCK:
        S.update(done=0, pages=0, failed=[], total=None, seen=set(), started=0.0,
                 finished=False, phase="idle", error=None, next_page=1, stop=False)
    log("[reset] data wiped")
    start_crawl()


def main():
    load_state()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"[serve] 0.0.0.0:{PORT}  data={os.path.abspath(DATA_DIR)}")

    if SELF_PING:
        threading.Thread(target=self_ping_loop, daemon=True).start()

    if AUTOSTART and not S["finished"]:
        threading.Thread(target=lambda: (time.sleep(3), start_crawl(),
                                         log("[boot] crawl auto-started")), daemon=True).start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        S["stop"] = True
        save_state()
        srv.shutdown()
        log("[bye] checkpoint saved")


if __name__ == "__main__":
    main()
