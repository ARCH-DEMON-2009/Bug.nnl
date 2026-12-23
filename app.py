#!/usr/bin/env python3
"""
Crawl the unauthenticated plan_leads endpoint, write users.json, serve a
download page + a searchable /users browser, keep a free-tier instance awake.

Crawl fixes:
  * probes pagination param names and adopts the server's real page size
  * concurrency gate (default 2) instead of 6 parallel blasts
  * 429/403/503 aware backoff in tens of seconds, honouring Retry-After
  * stall watchdog: cuts concurrency, grows the gap, then marks "stalled"

Browser:
  /users        responsive card view + live search + detail modal
  /api/users    JSON feed (q= search, limit, offset)

Env:
  PORT, RENDER_EXTERNAL_URL, PING_SECONDS, SELF_PING, AUTOSTART
  DATA_DIR, PAGE_SIZE, CONC, GAP_MS, STALL_SECS, DEDUPE, MAX_PAGES
  API_BASE, ENDPOINT, SCHEME, SEARCH_MAX_LINES, RECENT_MAX

Python 3.8+. Standard library only.
"""

import json
import math
import os
import random
import shutil
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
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
CONC_MAX = max(1, int(os.environ.get("CONC", "2")))
GAP = max(0.0, int(os.environ.get("GAP_MS", "150")) / 1000.0)
STALL_SECS = max(20, int(os.environ.get("STALL_SECS", "75")))
DEDUPE = os.environ.get("DEDUPE", "1") == "1"
MAX_PAGES = int(os.environ.get("MAX_PAGES", "0"))
MAXTRY = 6
RECENT_MAX = max(50, int(os.environ.get("RECENT_MAX", "500")))
SEARCH_MAX_LINES = max(10000, int(os.environ.get("SEARCH_MAX_LINES", "200000")))
SEARCH_LIMIT_MAX = 200

SCHEMES = [
    {"mode": "page", "p": "page", "s": "page_size"},
    {"mode": "page", "p": "page", "s": "limit"},
    {"mode": "page", "p": "page_number", "s": "page_size"},
    {"mode": "page", "p": "p", "s": "per_page"},
    {"mode": "offset", "p": "offset", "s": "limit"},
    {"mode": "offset", "p": "start", "s": "limit"},
    {"mode": "page", "p": "page", "s": "per_page"},
    {"mode": "page", "p": "p", "s": "page_size"},
]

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
    "conc": CONC_MAX, "gap": GAP, "inflight": 0, "last_ok": time.time(),
    "strikes": 0, "throttled": 0, "scheme": "probing", "eff": 0, "last_page": 0,
    "recent": deque(maxlen=RECENT_MAX),
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ─────────────────────────── fetch ───────────────────────────
def build_url(idx, size, scheme):
    if scheme["mode"] == "offset":
        return f"{BASE}{ENDPOINT}?{scheme['p']}={(idx - 1) * size}&{scheme['s']}={size}"
    return f"{BASE}{ENDPOINT}?{scheme['p']}={idx}&{scheme['s']}={size}"


def _open(url, timeout=45):
    req = urllib.request.Request(url, headers={
        "Accept": "application/json", "User-Agent": UA,
        "Accept-Language": "en-US,en;q=0.9",
    })
    return urllib.request.urlopen(req, timeout=timeout)


def _parse(payload):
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
    return []


def _raw(scheme, idx, size):
    try:
        with _open(build_url(idx, size, scheme)) as resp:
            if resp.status == 404:
                return []
            return _parse(json.loads(resp.read().decode("utf-8", "replace")))
    except urllib.error.HTTPError as exc:
        return [] if exc.code == 404 else None
    except Exception:
        return None


def backoff(attempt, retry_after=None):
    wait = min(45.0, 1.6 ** attempt) * (0.7 + random.random() * 0.6)
    if retry_after:
        try:
            wait = max(wait, min(120.0, float(retry_after)))
        except ValueError:
            pass
    return wait


def fetch_page(idx, size, scheme):
    url = build_url(idx, size, scheme)
    for a in range(MAXTRY):
        if S["stop"]:
            return None
        try:
            with _open(url) as resp:
                if resp.status == 404:
                    return []
                return _parse(json.loads(resp.read().decode("utf-8", "replace")))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return []
            if exc.code in (429, 403, 503, 502, 504):
                with LOCK:
                    S["throttled"] += 1
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                time.sleep(backoff(a, retry_after))
            else:
                time.sleep(backoff(a))
        except Exception:
            time.sleep(backoff(a))
    return None


def key_of(rec):
    for f in KEY_FIELDS:
        v = rec.get(f)
        if v not in (None, "", 0):
            return f"{f}:{v}"
    return "h:" + str(hash(json.dumps(rec, sort_keys=True)))


# ─────────────────────────── scheme probe ───────────────────────────
def probe_scheme():
    forced = os.environ.get("SCHEME", "")
    candidates = SCHEMES
    if ":" in forced:
        p, s = forced.split(":", 1)
        candidates = [{"mode": "offset" if p in ("offset", "start") else "page", "p": p, "s": s}]

    for scheme in candidates:
        a = _raw(scheme, 1, PAGE_SIZE)
        if a and isinstance(a, list) and len(a) > 0:
            return scheme, PAGE_SIZE
    return None, 0


def diagnose():
    out = []
    for scheme in SCHEMES:
        a = _raw(scheme, 1, PAGE_SIZE)
        b = _raw(scheme, 2, PAGE_SIZE)
        ka = {key_of(r) for r in (a or []) if isinstance(r, dict)}
        kb = {key_of(r) for r in (b or []) if isinstance(r, dict)}
        out.append({
            "scheme": f"{scheme['p']}:{scheme['s']}",
            "page1": None if a is None else len(a),
            "page2": None if b is None else len(b),
            "overlap": len(ka & kb),
            "usable": bool(ka and kb and not (ka & kb)),
            "sample_url": build_url(2, PAGE_SIZE, scheme),
        })
    return out


# ─────────────────────────── gate ───────────────────────────
def gate():
    while not S["stop"]:
        with LOCK:
            if S["inflight"] < S["conc"]:
                S["inflight"] += 1
                return True
        time.sleep(0.05)
    return False


def ungate():
    with LOCK:
        S["inflight"] = max(0, S["inflight"] - 1)


def watchdog():
    while not S["stop"]:
        time.sleep(5)
        with LOCK:
            if S["phase"] not in ("running", "retrying"):
                continue
            idle = time.time() - S["last_ok"]
            if idle < STALL_SECS:
                continue
            S["strikes"] += 1
            strike, conc = S["strikes"], S["conc"]
        if strike <= 2 and conc > 1:
            with LOCK:
                S["conc"] = conc - 1
            log(f"[wd] stall {int(idle)}s → concurrency {conc - 1}")
        elif strike <= 4:
            with LOCK:
                S["gap"] = min(3.0, S["gap"] * 2 + 0.25)
                g = S["gap"]
            log(f"[wd] stall {int(idle)}s → gap {g:.2f}s")
        else:
            with LOCK:
                S["phase"] = "stalled"
                S["error"] = f"no data for {int(idle)}s at conc 1 — throttled hard or blocked"
                S["stop"] = True
            log("[wd] STALLED — see /diagnose, then try CONC=1 GAP_MS=600")
            return
        with LOCK:
            S["last_ok"] = time.time() - STALL_SECS + 10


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
                    rec = json.loads(line)
                    S["seen"].add(key_of(rec))
                    S["recent"].append(rec)
                except Exception:
                    pass
        S["done"] = len(S["seen"])
    if S["next_page"] > 1:
        log(f"[resume] page {S['next_page']}, {S['done']} records on disk, "
            f"{len(S['failed'])} failed pages pending")


# ─────────────────────────── crawl ───────────────────────────
def crawl(size, conc, max_pages, gap, dedupe):
    S["phase"] = "probing"
    S["stop"] = False
    scheme, eff = probe_scheme()
    if not scheme:
        S["phase"] = "error"
        S["error"] = "no working pagination scheme — open /diagnose"
        log("[fatal] probe failed; hit /diagnose")
        return
    with LOCK:
        S["scheme"] = f"{scheme['p']}:{scheme['s']} ({scheme['mode']})"
        S["eff"] = eff
        S["conc"] = conc
        S["last_ok"] = time.time()
    log(f"[probe] scheme={scheme['p']}:{scheme['s']} effective_size={eff} "
        f"(server total={S['total']})")
    if eff < size:
        log(f"[probe] server caps page size at {eff}; requested {size} ignored")

    total = S["total"]
    start = S["next_page"]
    last_page = (start + max_pages - 1) if max_pages else (
        math.ceil(total / eff) if total else 10 ** 9)
    with LOCK:
        S["last_page"] = last_page
    log(f"[plan] pages {start}..{last_page} at conc={conc} gap={gap}s")
    threading.Thread(target=watchdog, daemon=True).start()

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
            if not gate():
                return
            try:
                records = fetch_page(page, eff, scheme)
            finally:
                ungate()
            if records is None:
                with LOCK:
                    S["failed"].append(page)
                continue
            with LOCK:
                S["last_ok"] = time.time()
                S["strikes"] = 0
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
                    S["recent"].extend(buf)
            with LOCK:
                counter["n"] += 1
                due = counter["n"] >= 15
                if due:
                    counter["n"] = 0
            if due:
                save_state()
            with LOCK:
                g = S["gap"]
            if g:
                time.sleep(g)

    try:
        with ThreadPoolExecutor(max_workers=conc) as pool:
            for fut in [pool.submit(worker) for _ in range(conc)]:
                fut.result()
    finally:
        fh.close()

    if S["phase"] == "stalled":
        save_state()
        return
    if S["stop"]:
        S["phase"] = "paused"
        log("[paused] restart or press resume")
        return

    if S["failed"]:
        S["phase"] = "retrying"
        still = []
        for page in list(S["failed"]):
            records = fetch_page(page, eff, scheme)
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
                with LOCK:
                    S["recent"].extend(fresh)
            time.sleep(max(0.25, S["gap"]))
        S["failed"] = still

    S["phase"] = "finalizing"
    finalize()
    S["finished"] = True
    S["phase"] = "done"
    save_state()
    with open(MANIFEST, "w") as fh2:
        json.dump({
            "endpoint": ENDPOINT, "scheme": S["scheme"], "effective_size": eff,
            "records": S["done"], "pages": S["pages"], "failed_pages": S["failed"],
            "total_reported": S["total"], "throttled_hits": S["throttled"],
            "finished_at": time.time(),
        }, fh2, indent=2)
    log(f"[done] {S['done']} records -> {OUTFILE} · {len(S['failed'])} pages still failed")


def finalize():
    if not os.path.exists(NDJSON):
        return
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
            target=lambda: _guard(crawl, PAGE_SIZE, CONC_MAX, MAX_PAGES, GAP, DEDUPE),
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


def retry_failed():
    if not S["failed"]:
        return
    scheme = {"mode": "page", "p": "page", "s": "page_size"}
    if S["scheme"] and ":" in S["scheme"]:
        p, s = S["scheme"].split(" ")[0].split(":", 1)
        scheme = {"mode": "offset" if p in ("offset", "start") else "page", "p": p, "s": s}
    eff = S["eff"] or PAGE_SIZE
    pages = list(S["failed"])
    S["failed"] = []
    recovered = 0
    for page in pages:
        records = fetch_page(page, eff, scheme)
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
            with LOCK:
                S["recent"].extend(fresh)
        time.sleep(max(0.25, S["gap"]))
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
                 finished=False, phase="idle", error=None, next_page=1, stop=False,
                 conc=CONC_MAX, gap=GAP, strikes=0, throttled=0, last_page=0,
                 last_ok=time.time(), inflight=0)
        S["recent"].clear()
    log("[reset] data wiped")
    start_crawl()


# ─────────────────────────── search ───────────────────────────
def scan_search(q, limit):
    """Stream the ndjson, match case-insensitively, stop at the scan budget."""
    needle = q.lower().encode()
    out, scanned, truncated = [], 0, False
    if not os.path.exists(NDJSON):
        return out, False
    with open(NDJSON, "rb") as fh:
        for line in fh:
            scanned += 1
            if scanned > SEARCH_MAX_LINES:
                truncated = True
                break
            if needle in line.lower():
                try:
                    out.append(json.loads(line))
                except Exception:
                    continue
                if len(out) >= limit:
                    truncated = True
                    break
    return out, truncated


# ─────────────────────────── keep-alive ───────────────────────────
def self_ping_loop():
    url = (os.environ.get("RENDER_EXTERNAL_URL") or "").rstrip("/")
    target = (url + "/health") if url else f"http://127.0.0.1:{PORT}/health"
    log(f"[ping] every {PING_SECONDS}s -> {target}")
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


# ─────────────────────────── home page ───────────────────────────
PAGE = """<!doctype html>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>NNL user dump</title>
<style>
:root{--bg:#0b0f14;--p:#111823;--l:#1e2a3a;--t:#e0e0e0;--d:#7f8c8d;--g:#2ecc71;--r:#e74c3c;--c:#3498db}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--t);font:13px ui-monospace,Menlo,Consolas,monospace;padding:24px;max-width:860px}
h1{font-size:15px;color:var(--g);margin:0 0 4px}
p{color:var(--d);line-height:1.6}
.card{background:var(--p);border:1px solid var(--l);border-radius:6px;padding:14px;margin:14px 0}
.card h2{margin:0 0 8px;font-size:11px;color:var(--c);text-transform:uppercase;letter-spacing:.4px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(112px,1fr));gap:8px}
.st{background:#080d13;border:1px solid var(--l);border-radius:4px;padding:8px 10px}
.st b{display:block;font-size:19px;color:var(--g);font-variant-numeric:tabular-nums}
.st span{font-size:9.5px;color:var(--d);text-transform:uppercase}
.st.e b{color:var(--r)} .st.w b{color:#ffb020} .st.c b{color:var(--c)}
.bar{height:9px;background:#080d13;border:1px solid var(--l);border-radius:5px;overflow:hidden;margin-top:12px}
.bar i{display:block;height:100%;width:0;background:linear-gradient(90deg,#3f5c12,#9ae600);transition:width .3s}
.dl{display:inline-block;margin-top:12px;padding:11px 20px;border:1px solid #3f5c12;background:#1b2b0d;color:var(--g);border-radius:5px;text-decoration:none;font-weight:700}
.dl.off{opacity:.45;pointer-events:none}
button,a.btn{background:#16202c;border:1px solid var(--l);color:var(--t);font:inherit;padding:7px 12px;border-radius:4px;cursor:pointer;margin:0 4px 4px 0;text-decoration:none;display:inline-block}
button:hover,a.btn:hover{border-color:var(--c);color:var(--c)}
button.k{background:#2a1114;border-color:#4a1620;color:var(--r)}
code{background:#080d13;border:1px solid var(--l);padding:1px 4px;border-radius:3px;color:var(--c)}
</style>
<h1>NNL · unauthenticated user dump</h1>
<p>Bug 1 — <code>GET __ENDPOINT__</code> · scheme <b id="sch">–</b> · size <b id="eff">–</b></p>
<p style="font-size:11px;color:var(--d);margin-top:-10px;">Data from external API • Real-time pagination • Powered by NNL</p>
<div class="stat-bar" style="background:var(--p);border:1px solid var(--l);border-radius:0 0 10px 10px;padding:8px 12px;margin:-8px -10px 12px -10px;">
  <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(80px,1fr));gap:8px;">
    <div><b id="stat-rec">0</b><span>records</span></div>
    <div><b id="stat-pgs">0</b><span>pages</span></div>
    <div><b id="stat-tot">–</b><span>total</span></div>
  </div>
</div>

<div class="card">
  <h2>crawl</h2>
  <div class="grid">
    <div class="st"><b id="rec">0</b><span>records</span></div>
    <div class="st"><b id="pgs">0</b><span>pages ok</span></div>
    <div class="st"><b id="tot">–</b><span>server total</span></div>
    <div class="st"><b id="rate">0</b><span>rec/sec</span></div>
    <div class="st w"><b id="eta">–</b><span>eta</span></div>
    <div class="st e"><b id="fail">0</b><span>failed pages</span></div>
  </div>
  <div class="bar"><i id="pi"></i></div>
  <p id="phase" style="margin:12px 0 0">loading…</p>
  <a class="dl off" id="dl" href="/users.json" download="users.json">⬇ download users.json</a>
</div>

<div class="card">
  <h2>throttle</h2>
  <div class="grid">
    <div class="st"><b id="cc">0</b><span>concurrency</span></div>
    <div class="st"><b id="gg">0</b><span>gap ms</span></div>
    <div class="st w"><b id="thr">0</b><span>429/403 hits</span></div>
    <div class="st e"><b id="sks">0</b><span>strikes</span></div>
  </div>
  <button onclick="location.href='/diagnose'">diagnose pagination</button>
</div>

<div class="card">
  <h2>keep-alive / controls</h2>
  <div class="grid">
    <div class="st"><b id="up">0s</b><span>uptime</span></div>
    <div class="st"><b id="pn">0</b><span>pings</span></div>
    <div class="st e"><b id="pf">0</b><span>ping fails</span></div>
  </div>
  <p id="wake" style="margin:10px 0 0"></p>
  <a class="btn" style="background:var(--g);color:var(--bg);" href="/users">👥 browse fetched users</a>
  <button id="go">▶ resume crawl</button>
  <button id="rtry">↻ retry failed pages</button>
  <button onclick="location.href='/manifest.json'">manifest</button>
  <button onclick="location.href='/health'">health</button>
  <button class="k" id="reset">✕ wipe &amp; restart</button>
</div>

<script>
const f=n=>n.toLocaleString(), $=i=>document.getElementById(i);
async function tick(){
  try{
    const s=await (await fetch('/status')).json();
    $('rec').textContent=f(s.done); $('pgs').textContent=f(s.pages);
    $('tot').textContent=s.total==null?'–':f(s.total);
    $('rate').textContent=s.rate.toFixed(1); $('fail').textContent=f(s.failed);
    $('eta').textContent=s.eta; $('pi').style.width=Math.min(100,s.pct)+'%';
    $('phase').textContent=s.phase+(s.error?' · '+s.error:'');
    $('dl').className='dl'+(s.done?'':' off');
    $('sch').textContent=s.scheme||'–'; $('eff').textContent=s.eff||'–';
    $('cc').textContent=s.conc; $('gg').textContent=Math.round(s.gap*1000);
    $('thr').textContent=f(s.throttled); $('sks').textContent=s.strikes;
    $('up').textContent=Math.floor(s.uptime)+'s'; $('pn').textContent=f(s.pings);
    $('pf').textContent=f(s.ping_fail);
    $('wake').textContent = s.keepalive ? 'keep-alive active every '+s.ping_seconds+'s'
                                         : 'keep-alive OFF — spins down after 15 min';
  }catch(e){ $('phase').textContent='server unreachable'; }
  setTimeout(tick,1500);
}
tick();
$('go').onclick=()=>fetch('/start',{method:'POST'});
$('rtry').onclick=()=>fetch('/retry',{method:'POST'});
$('reset').onclick=()=>{ if(confirm('Delete local data and restart the crawl?')) fetch('/reset',{method:'POST'}); };
</script>
"""


# ─────────────────────────── users page ───────────────────────────
USERS_PAGE = """<!doctype html>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Fetched users · NNL dump</title>
<style>
:root{--bg:#0b0f14;--p:#111823;--l:#1e2a3a;--t:#e0e0e0;--d:#7f8c8d;--g:#2ecc71;--r:#e74c3c;--c:#3498db}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--t);font:13px ui-monospace,Menlo,Consolas,monospace}
header{position:sticky;top:0;z-index:20;background:rgba(11,15,20,.96);backdrop-filter:blur(8px);border-bottom:1px solid var(--l);padding:12px 16px}
.hrow{display:flex;gap:10px;align-items:center;flex-wrap:wrap;max-width:1400px;margin:0 auto}
h1{font-size:13px;color:var(--g);margin:0;white-space:nowrap}
h1 a{color:inherit;text-decoration:none}
.count{color:var(--d);font-size:11px;white-space:nowrap}
.spacer{flex:1}
input[type=search]{flex:1 1 260px;min-width:160px;background:#080d13;border:1px solid var(--l);color:var(--t);font:inherit;padding:9px 12px;border-radius:5px;outline:none}
input[type=search]:focus{border-color:var(--c);box-shadow:0 0 0 2px rgba(56,208,255,.15)}
button,a.btn{background:#16202c;border:1px solid var(--l);color:var(--t);font:inherit;padding:8px 12px;border-radius:5px;cursor:pointer;text-decoration:none;white-space:nowrap}
button:hover,a.btn:hover{border-color:var(--c);color:var(--c)}
main{max-width:1400px;margin:0 auto;padding:16px;display:grid;gap:10px;grid-template-columns:repeat(auto-fill,minmax(320px,1fr))}
.card{background:var(--p);border:1px solid var(--l);border-radius:7px;padding:12px;cursor:pointer;transition:border-color .15s,transform .15s;overflow:hidden}
.card:hover{border-color:var(--c);transform:translateY(-1px)}
.card:focus-visible{outline:2px solid var(--c);outline-offset:2px}
.name{font-weight:700;color:#fff;font-size:14px;margin-bottom:6px;overflow-wrap:anywhere}
.name .idc{color:var(--d);font-weight:400;font-size:10.5px}
.field{display:flex;gap:8px;font-size:11.5px;line-height:1.7;color:var(--d);overflow-wrap:anywhere}
.field b{color:var(--d);font-weight:400;min-width:52px;flex:none;text-transform:uppercase;font-size:9.5px;padding-top:2px}
.field span{color:var(--t)}
.badge{display:inline-block;font-size:9px;padding:1px 6px;border-radius:3px;border:1px solid #3f5c12;background:#1b2b0d;color:var(--g);margin-left:6px;vertical-align:middle;text-transform:uppercase}
.badge.no{border-color:#4a1620;background:#2a1114;color:var(--r)}
.empty{grid-column:1/-1;text-align:center;color:var(--d);padding:60px 20px;line-height:2}
.empty b{color:var(--t)}
.more{grid-column:1/-1;text-align:center;padding:16px}
.note{grid-column:1/-1;font-size:11px;color:#ffb020;text-align:center;padding:6px}
.overlay{position:fixed;inset:0;background:rgba(4,7,10,.8);display:none;z-index:50;padding:16px;overflow:auto}
.overlay.on{display:block}
.sheet{max-width:760px;margin:0 auto;background:var(--p);border:1px solid var(--l);border-radius:8px;padding:16px}
.sheet h2{font-size:13px;color:var(--c);margin:0 0 12px;overflow-wrap:anywhere}
.sheet pre{background:#080d13;border:1px solid var(--l);border-radius:6px;padding:12px;overflow:auto;max-height:60vh;font-size:11.5px;line-height:1.6;color:var(--t)}
.sheet .acts{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
</style>
<header>
  <div class="hrow">
    <h1><a href="/">← NNL dump</a></h1>
    <span class="count" id="count">–</span>
    <div class="spacer"></div>
    <input type="search" id="q" placeholder="search name, mobile, email, college, city… (type to search)" autocomplete="off" autofocus>
    <button id="clear">clear</button>
    <a class="btn" href="/users.json" download>⬇ json</a>
<a class="btn" style="margin-left:10px;" href="/dashboard">📊 dashboard</a>
  </div>
</header>
<main id="out"></main>
<div class="overlay" id="ov">
  <div class="sheet">
    <h2 id="ovTitle">record</h2>
    <pre id="ovBody"></pre>
    <div class="acts">
      <button id="ovCopy">copy json</button>
      <button id="ovClose">close</button>
    </div>
  </div>
</div>
<script>
const out=document.getElementById('out'), q=document.getElementById('q');
const ov=document.getElementById('ov'), ovBody=document.getElementById('ovBody');
const ovTitle=document.getElementById('ovTitle'), countEl=document.getElementById('count');
let offset=0, busy=false, done=false, mode='recent', lastQ='', cache=[];

const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const first=(o,...ks)=>{for(const k of ks){const v=k.split('.').reduce((a,b)=>a&&a[b],o);if(v!=null&&v!=='')return v}return null};

function card(r,i){
  const prof=r.profile||{}, col=prof.college_name||{};
  const name=first(r,'full_name','name')||[r.first_name,r.last_name].filter(Boolean).join(' ')||'(no name)';
  const id=first(r,'id','pk');
  const ver=r.mobile_verified;
  const fields=[];
  const mob=first(r,'mobile'); if(mob) fields.push(['mobile',mob]);
  const mail=first(r,'email'); if(mail) fields.push(['email',mail]);
  const co=first(col,'title')||first(r,'college_name'); if(co) fields.push(['college',co]);
  const city=(prof.college_city&&prof.college_city.title)||(r.college_city&&r.college_city.title); if(city) fields.push(['city',city]);
  const st=first(col,'state')||first(r,'college_state'); if(st) fields.push(['state',st]);
  const addr=first(r,'address'); if(addr) fields.push(['address',addr]);
  return `<div class="card" tabindex="0" data-i="${i}">
    <div class="name">${esc(name)}${ver===true?'<span class="badge">verified</span>':ver===false?'<span class="badge no">unverified</span>':''} ${id?`<span class="idc">#${esc(id)}</span>`:''}</div>
    ${fields.map(([k,v])=>`<div class="field"><b>${k}</b><span>${esc(v)}</span></div>`).join('')}
  </div>`;
}

function render(rows,trunc){
  const base=cache.length;
  for(const r of rows) cache.push(r);
  if(!rows.length&&base===0){
    out.innerHTML='<div class="empty"><b>Nothing yet</b><br>waiting for the crawl to store records</div>';
    return;
  }
  out.insertAdjacentHTML('beforeend',rows.map((r,i)=>card(r,base+i)).join(''));
  document.querySelectorAll('.more,.note,.empty').forEach(e=>e.remove());
  if(trunc) out.insertAdjacentHTML('beforeend','<div class="note">result cap or scan budget reached — narrow the search</div>');
  if(rows.length&&!done) out.insertAdjacentHTML('beforeend','<div class="more"><button id="more">load more</button></div>');
  const b=document.getElementById('more'); if(b) b.onclick=load;
}

async function load(){
  if(busy||done) return; busy=true;
  const url=mode==='search'
    ? `/api/users?q=${encodeURIComponent(lastQ)}&limit=60`
    : `/api/users?limit=60&offset=${offset}`;
  try{
    const r=await fetch(url), j=await r.json();
    countEl.textContent=Number(j.total||0).toLocaleString()+' fetched';
    offset+=j.rows.length;
    if(!j.rows.length||mode==='search') done=true;
    render(j.rows,!!j.truncated);
  }catch(e){
    out.insertAdjacentHTML('beforeend','<div class="note">request failed</div>');
  }
  busy=false;
}

function reset(){ out.innerHTML=''; offset=0; done=false; cache=[]; }

let t;
q.addEventListener('input',()=>{
  clearTimeout(t);
  t=setTimeout(()=>{
    const v=q.value.trim();
    reset();
    if(v.length<2){ mode='recent'; lastQ=''; load(); return }
    mode='search'; lastQ=v; load();
  },280);
});
document.getElementById('clear').onclick=()=>{ q.value=''; reset(); mode='recent'; lastQ=''; load() };

function openRec(el){
  const rec=cache[+el.dataset.i];
  if(!rec) return;
  ovTitle.textContent=el.querySelector('.name').textContent.trim();
  ovBody.textContent=JSON.stringify(rec,null,2);
  ov.classList.add('on');
}
out.addEventListener('click',e=>{ const c=e.target.closest('.card'); if(c) openRec(c) });
out.addEventListener('keydown',e=>{
  if(e.key!=='Enter') return;
  const c=e.target.closest('.card'); if(c) openRec(c);
});

document.getElementById('ovClose').onclick=()=>ov.classList.remove('on');
ov.onclick=e=>{ if(e.target===ov) ov.classList.remove('on') };
document.getElementById('ovCopy').onclick=()=>navigator.clipboard.writeText(ovBody.textContent);
document.addEventListener('keydown',e=>{ if(e.key==='Escape') ov.classList.remove('on') });

reset(); load();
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
        parts = urllib.parse.urlsplit(self.path)
        path = parts.path

        if path == "/health":
            with LOCK:
                return self._send(200, json.dumps({
                    "ok": True, "uptime": int(time.time() - BOOT_TS),
                    "phase": S["phase"], "records": S["done"], "error": S["error"],
                }), "application/json")

        if path == "/diagnose":
            return self._send(200, json.dumps({
                "scheme_in_use": S["scheme"], "effective_size": S["eff"],
                "server_total": S["total"], "results": diagnose(),
            }, indent=2), "application/json")

        if path in ("/", "/index.html"):
            return self._send(200, PAGE.replace("__ENDPOINT__", ENDPOINT))

        if path == "/users":
            return self._send(200, USERS_PAGE)

        if path == "/api/users":
            return self._api_users(urllib.parse.parse_qs(parts.query))

        if path == "/status":
            with LOCK:
                done, pages, total, failed = S["done"], S["pages"], S["total"], len(S["failed"])
                phase, error = S["phase"], S["error"]
                pings, ping_fail, last_ping = S["pings"], S["ping_fail"], S["last_ping"]
                conc, gap, strikes, thr = S["conc"], S["gap"], S["strikes"], S["throttled"]
                scheme, eff = S["scheme"], S["eff"]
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
                "conc": conc, "gap": gap, "strikes": strikes, "throttled": thr,
                "scheme": scheme, "eff": eff,
            }), "application/json")

        if path == "/manifest.json":
            if os.path.exists(MANIFEST):
                return self._send(200, open(MANIFEST, "rb").read(), "application/json")
            with LOCK:
                snap = {"records": S["done"], "pages": S["pages"],
                        "failed_pages": S["failed"], "scheme": S["scheme"]}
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

        if path == "/dashboard":
            with LOCK:
                snap = {"records": S["done"], "pages": S["pages"],
                        "failed_pages": S["failed"], "scheme": S["scheme"],
                        "eff": S["eff"], "conc": S["conc"], "gap": S["gap"]}
            return self._send(200, json.dumps(snap, indent=2), "application/json")

    def _api_users(self, qs):
        try:
            limit = min(SEARCH_LIMIT_MAX, max(1, int(qs.get("limit", ["60"])[0])))
        except ValueError:
            limit = 60
        try:
            offset = max(0, int(qs.get("offset", ["0"])[0]))
        except ValueError:
            offset = 0
        term = (qs.get("q", [""])[0] or "").strip()

        try:
            with LOCK:
                total_known = S["done"]
            if len(term) >= 2:
                rows, truncated = scan_search(term, limit)
                mode = "search"
            else:
                with LOCK:
                    buf = list(S["recent"])
                buf.reverse()
                rows = buf[offset:offset + limit]
                truncated = len(buf) > offset + limit
                total_known = total_known or len(buf)
                mode = "recent"
            return self._send(200, json.dumps({
                "rows": rows, "mode": mode, "truncated": truncated, "total": total_known,
            }, ensure_ascii=False), "application/json")
        except Exception as exc:
            return self._send(500, json.dumps({"error": str(exc), "rows": []}),
                              "application/json")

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


def main():
    load_state()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"[serve] 0.0.0.0:{PORT}  data={os.path.abspath(DATA_DIR)}")

    if SELF_PING:
        threading.Thread(target=self_ping_loop, daemon=True).start()

    if AUTOSTART and not S["finished"]:
        threading.Thread(target=lambda: (time.sleep(4), start_crawl(),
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
