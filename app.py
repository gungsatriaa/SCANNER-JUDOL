"""Judol Monitor: dashboard + worker.

- Batch      : tiap BATCH_MIN menit (atau tombol "Ambil 50 link") ambil BATCH_SIZE link baru, cek status + screenshot
- Discovery  : sumber dirotasi (urlscan, Bing, crt.sh) agar tidak kena rate limit; HaGeZi tiap hari
- Antrean    : maksimal QUEUE_MAX link; kalau penuh, pencarian dijeda sampai antrean habis
- Realtime   : dashboard menerima perubahan lewat Server-Sent Events (/api/stream)
- Komdigi    : daftar trustpositif diunduh tiap hari ke komdigi.db, domain baru langsung dicocokkan
- Label      : worker terpisah memberi label situs online baru; situs valid hanya dicek ulang lewat tombol "Cek semua link"
Jalankan (1 worker saja, karena worker latar ada di dalam proses): uvicorn app:app --host 127.0.0.1 --port 8000
"""
import asyncio, csv, io, ipaddress, json, os, secrets, sqlite3, time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlparse

for line in Path(__file__).with_name(".env").read_text().splitlines() if Path(__file__).with_name(".env").exists() else []:
    if "=" in line and not line.lstrip().startswith("#"):
        k, v = line.split("=", 1); os.environ.setdefault(k.strip(), v.strip())

import requests
from fastapi import Depends, FastAPI, Form, HTTPException
from fastapi.responses import FileResponse, Response, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from playwright.async_api import async_playwright

import judol_scanner as js

DATA = Path(os.environ.get("DATA_DIR", Path(__file__).with_name("data"))); (DATA / "screenshots").mkdir(parents=True, exist_ok=True)
PASSWORD = os.environ.get("ADMIN_PASSWORD") or exit("Isi ADMIN_PASSWORD di .env")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 100))
BATCH_MIN = float(os.environ.get("BATCH_MIN", 5))
CONCURRENCY = int(os.environ.get("CONCURRENCY", 10))
RECHECK_CONCURRENCY = int(os.environ.get("RECHECK_CONCURRENCY", 20))  # tab terpisah: online -> valid (pemberian label) & "Cek semua link"
QUEUE_MAX = int(os.environ.get("QUEUE_MAX", 40_000))
KOMDIGI_URL = "https://trustpositif.komdigi.go.id/assets/db/domains_isp"
KOMDIGI_DB = DATA / "komdigi.db"
STOP_FLAG = DATA / "pencarian_dihentikan"  # dihentikan panitia lewat tombol; hanya lanjut kalau tombol ditekan lagi
PAUSE_FLAG = DATA / "pencarian_dijeda"  # file penanda, agar status jeda bertahan saat restart
PRIORITY = "CASE source WHEN 'manual' THEN 0 WHEN 'bing' THEN 1 WHEN 'urlscan' THEN 2 WHEN 'crtsh' THEN 3 ELSE 4 END"

db = sqlite3.connect(DATA / "judol.db", check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript("""
CREATE TABLE IF NOT EXISTS sites (domain TEXT PRIMARY KEY, url TEXT, source TEXT, status TEXT DEFAULT 'pending',
  komdigi INTEGER DEFAULT 0, http_status TEXT, final_url TEXT, title TEXT, score INTEGER DEFAULT 0, keywords TEXT,
  screenshot TEXT, error TEXT, first_seen REAL, last_checked REAL, last_online REAL, batch_id INTEGER);
CREATE TABLE IF NOT EXISTS batches (id INTEGER PRIMARY KEY, trigger TEXT, started REAL, finished REAL, total INTEGER);
CREATE INDEX IF NOT EXISTS sites_status ON sites(status, komdigi);
CREATE INDEX IF NOT EXISTS sites_batch ON sites(batch_id);
CREATE TABLE IF NOT EXISTS sent (host TEXT PRIMARY KEY, url TEXT, at REAL);""")
cols = [r[1] for r in db.execute("PRAGMA table_info(sites)")]  # migrasi DB yang sudah ada
if "manual" not in cols:
    db.executescript("ALTER TABLE sites ADD COLUMN manual TEXT; ALTER TABLE sites ADD COLUMN manual_at REAL;")
if "region" not in cols:
    db.executescript("ALTER TABLE sites ADD COLUMN region TEXT; ALTER TABLE sites ADD COLUMN indo_hint INTEGER DEFAULT 0;")
    db.executemany("UPDATE sites SET indo_hint=1 WHERE domain=?",  # tandai antrean lama yang domainnya berpola Indonesia
                   [(d,) for (d,) in db.execute("SELECT domain FROM sites WHERE status='pending'") if js.INDO_DOMAIN_RE.search(d)])
if "kind" not in cols:
    db.executescript("ALTER TABLE sites ADD COLUMN kind TEXT; ALTER TABLE sites ADD COLUMN signals TEXT;"
                     "ALTER TABLE sites ADD COLUMN kind_manual TEXT;"
                     "UPDATE sites SET last_checked=0 WHERE status='online';")  # klasifikasi ulang secepatnya
# situs yang sama tercatat dua kali (www.x.com dan x.com): versi www dipindah ke "Dihapus", bisa dikembalikan
db.execute("""UPDATE sites SET status='removed', manual='removed' WHERE domain LIKE 'www.%' AND status!='removed'
              AND substr(domain, 5) IN (SELECT domain FROM sites)""")
db.commit()
KIND = "COALESCE(kind_manual, kind)"  # penilaian panitia menang atas klasifikasi otomatis
# link valid = situs judi (bukan artikel/blog) yang masih online, belum di trustpositif, atau dikonfirmasi manual
VALID = f"status='online' AND komdigi=0 AND ({KIND}='judi' OR manual='online')"

log, state = [], {"next_auto": 0, "batch": None, "komdigi_updated": None, "cursor": 0,
                  "recheck": {"total": 0, "done": 0, "started": 0, "running": False}}
recheck_queue = []  # domain yang diminta dicek ulang lewat tombol "Cek semua link"
batch_lock = asyncio.Lock()
JOBS = ([("urlscan", q) for q in js.QUERIES] + [("bing", q) for q in js.BING_QUERIES]
        + [("crtsh", w) for w in js.CRTSH_WORDS])


waiters = set()  # satu Event per dashboard yang sedang terbuka
inflight = {}  # domain -> waktu mulai dibuka, untuk ditampilkan di dashboard
busy = set()  # domain yang sedang menunggu/dicek, agar satu situs tidak pernah dicek dua kali bersamaan


def changed():
    for e in list(waiters):
        e.set()


def note(msg):
    print(msg, flush=True); log.insert(0, [time.time(), msg]); del log[40:]
    changed()


# ---------- Komdigi ----------
def komdigi_listed(domains):
    if not KOMDIGI_DB.exists():
        return set()
    con, hit, ds = sqlite3.connect(KOMDIGI_DB), set(), list(domains)
    for i in range(0, len(ds), 400):
        chunk = ds[i:i + 400]
        keys = {d: d for d in chunk} | {d.removeprefix("www."): d for d in chunk}
        q = f"SELECT domain FROM blocked WHERE domain IN ({','.join('?' * len(keys))})"
        hit |= {keys[r[0]] for r in con.execute(q, list(keys))}
    con.close()
    return hit


def build_komdigi():
    tmp = KOMDIGI_DB.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    con = sqlite3.connect(tmp)
    con.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;"
                      "CREATE TABLE blocked (domain TEXT PRIMARY KEY) WITHOUT ROWID;")
    with requests.get(KOMDIGI_URL, stream=True, timeout=600) as r:  # ~230MB, di-stream agar hemat RAM
        r.raise_for_status()
        buf = []
        for line in r.iter_lines():
            buf.append((line.decode(errors="ignore").strip().lower(),))
            if len(buf) >= 100_000:
                con.executemany("INSERT OR IGNORE INTO blocked VALUES (?)", buf); buf.clear()
        con.executemany("INSERT OR IGNORE INTO blocked VALUES (?)", buf)
    n = con.execute("SELECT COUNT(*) FROM blocked").fetchone()[0]
    con.commit(); con.close()
    os.replace(tmp, KOMDIGI_DB)  # ganti atomik, pembaca lama tidak terganggu
    return n


def mark_komdigi(domains):
    hit = komdigi_listed(domains)
    db.executemany("UPDATE sites SET komdigi=1, status='blocked' WHERE domain=? AND manual IS NULL",  # tanda panitia menang
                   [(d,) for d in hit])
    db.commit()
    return len(hit)


async def daily_loop():
    while True:
        for attempt in range(3):
            try:  # server Komdigi kadang memutus unduhan di tengah jalan
                n = await asyncio.to_thread(build_komdigi)
                state["komdigi_updated"] = time.time()
                all_d = [r[0] for r in db.execute("SELECT domain FROM sites WHERE komdigi=0")]
                note(f"Daftar Komdigi diperbarui: {n:,} domain. {mark_komdigi(all_d)} situs kita ternyata sudah diblokir.")
                break
            except Exception as e:
                note(f"Gagal mengunduh daftar Komdigi (percobaan {attempt + 1} dari 3): {e}")
                await asyncio.sleep(60)
        try:
            if discovery_allowed():
                note(f"HaGeZi: {add_urls(await asyncio.to_thread(js.from_hagezi), 'hagezi')} domain baru")
        except Exception as e:
            note(f"HaGeZi gagal: {e}")
        await asyncio.sleep(24 * 3600)


# ---------- Discovery ----------
def add_urls(urls, source):
    found = {}
    for u in urls:
        u = u.strip()
        u = u if u.startswith("http") else "http://" + u
        d = (urlparse(u).hostname or "").lower().removeprefix("www.")  # www.x.com dan x.com = situs yang sama
        if "." in d and not db.execute("SELECT 1 FROM sites WHERE domain IN (?,?)", (d, "www." + d)).fetchone():
            found.setdefault(d, u)
    listed = komdigi_listed(found)  # yang sudah diblokir resmi langsung dicatat, tidak masuk antrean
    room = float("inf") if source == "manual" else QUEUE_MAX - queue_size()  # link manual selalu diterima
    new, now = 0, time.time()
    for d, u in found.items():
        if d not in listed and room <= 0:
            continue
        if db.execute("INSERT OR IGNORE INTO sites(domain,url,source,first_seen,status,komdigi,indo_hint) VALUES(?,?,?,?,?,?,?)",
                      (d, u, source, now, "blocked" if d in listed else "pending", int(d in listed),
                       int(bool(js.INDO_DOMAIN_RE.search(d))))).rowcount \
                and d not in listed:
            new += 1; room -= 1
    db.commit()
    discovery_allowed()  # perbarui status jeda kalau antrean baru saja penuh
    changed()
    return new


def discovery_allowed():
    if STOP_FLAG.exists():
        return False
    q = queue_size()
    if q == 0 and PAUSE_FLAG.exists():
        PAUSE_FLAG.unlink(); note("Antrean habis, pencarian link dilanjutkan.")
    elif q >= QUEUE_MAX and not PAUSE_FLAG.exists():
        PAUSE_FLAG.touch(); note(f"Antrean penuh ({q:,} link). Pencarian link dijeda sampai antrean habis.")
    return not PAUSE_FLAG.exists()


async def discover_step():
    if not discovery_allowed():
        return
    src, arg = JOBS[state["cursor"] % len(JOBS)]
    state["cursor"] += 1
    fn = {"urlscan": lambda: js.from_urlscan(arg, 500), "bing": lambda: js.from_bing(arg),
          "crtsh": lambda: js.from_crtsh(arg)}[src]
    try:
        urls = await asyncio.to_thread(fn)
        if STOP_FLAG.exists():  # dihentikan saat permintaan masih berjalan: buang hasilnya
            return
        note(f"{src} “{arg}”: {add_urls(urls, src)} link baru")
    except Exception as e:
        note(f"{src} “{arg}” gagal: {str(e)[:120]}")


def queue_size():
    return db.execute("SELECT COUNT(*) FROM sites WHERE status='pending' AND komdigi=0").fetchone()[0]


# ---------- Checking ----------
async def check_one(browser, domain, sem):
    if domain in busy:
        return
    busy.add(domain)
    try:
        await _check_one(browser, domain, sem)
    finally:
        busy.discard(domain)


async def _check_one(browser, domain, sem):
    url, prev = db.execute("SELECT url, status FROM sites WHERE domain=?", (domain,)).fetchone()

    async def open_site():
        async with sem:  # semafor dipegang di sini agar tahu persis situs mana yang sedang dibuka
            inflight[domain] = time.time(); changed()
            try:
                return await js.check(browser, url, DATA / "screenshots", asyncio.Semaphore(1))
            finally:
                inflight.pop(domain, None)

    r = await open_site()
    if prev == "online" and r["error"]:  # timeout/jaringan sesaat (mis. server sibuk) jangan langsung buang situs valid
        await asyncio.sleep(10)
        r = await open_site()
    komdigi, manual = db.execute("SELECT komdigi, manual FROM sites WHERE domain=?", (domain,)).fetchone()
    status = "blocked" if komdigi or r["blocked"] else "online" if r["online"] else "offline"
    if manual and not komdigi:  # keputusan panitia menang atas cek otomatis, kecuali sudah resmi diblokir
        status = manual
    now = time.time()
    db.execute("""UPDATE sites SET status=?, http_status=?, final_url=?, title=?, score=?, keywords=?, error=?,
                  kind=COALESCE(NULLIF(?,''), kind), signals=COALESCE(NULLIF(?,''), signals), region=COALESCE(NULLIF(?,''), region),
                  screenshot=COALESCE(NULLIF(?,''), screenshot), last_checked=?,
                  last_online=CASE WHEN ?='online' THEN ? ELSE last_online END WHERE domain=?""",
               (status, str(r["status"]), r["final_url"], r["title"], r["judi_score"], r["keywords"], r["error"],
                r["kind"], r["signals"], r["region"],
                r["screenshot"], now, status, now, domain))
    db.commit()
    changed()


async def run_batch(trigger):
    async with batch_lock:
        for _ in range(len(JOBS)):  # isi antrean sampai cukup, maksimal satu putaran sumber
            if queue_size() >= BATCH_SIZE or not discovery_allowed():
                break
            await discover_step()
        if trigger == "auto":
            await discover_step()  # tetap ambil link segar tiap putaran otomatis
        domains = [r[0] for r in db.execute(
            f"SELECT domain FROM sites WHERE status='pending' AND komdigi=0 "  # Indonesia dulu, global tetap diproses sesudahnya
            f"ORDER BY source='manual' DESC, indo_hint DESC, {PRIORITY}, first_seen DESC LIMIT ?",
            (BATCH_SIZE,))]
        if not domains:
            note("Antrean kosong, tidak ada link baru untuk dicek."); return
        bid = db.execute("INSERT INTO batches(trigger, started, total) VALUES(?,?,?)",
                         (trigger, time.time(), len(domains))).lastrowid
        db.executemany("UPDATE sites SET batch_id=?, status='checking' WHERE domain=?", [(bid, d) for d in domains])
        db.commit()
        state["batch"] = bid
        note(f"Batch #{bid} dimulai ({'otomatis' if trigger == 'auto' else 'diminta manual'}): {len(domains)} link")
        sem = asyncio.Semaphore(CONCURRENCY)
        res = await asyncio.gather(*(check_one(app.state.browser, d, sem) for d in domains), return_exceptions=True)
        for d, e in zip(domains, res):
            if isinstance(e, Exception):
                db.execute("UPDATE sites SET status='offline', error=?, last_checked=? WHERE domain=?",
                           (str(e)[:200], time.time(), d))
        db.execute("UPDATE batches SET finished=? WHERE id=?", (time.time(), bid)); db.commit()
        state["batch"] = None
        online = db.execute("SELECT COUNT(*) FROM sites WHERE batch_id=? AND status='online'", (bid,)).fetchone()[0]
        note(f"Batch #{bid} selesai: {online} dari {len(domains)} masih online")


async def auto_loop():
    while True:
        state["next_auto"] = time.time() + BATCH_MIN * 60
        if not batch_lock.locked():
            try:
                await run_batch("auto")
            except Exception as e:
                note(f"Batch otomatis gagal: {e}")
        await asyncio.sleep(max(5, state["next_auto"] - time.time()))


UNLABELED = "status='online' AND (kind IS NULL OR region IS NULL)"


async def recheck_loop():
    # worker sendiri, jalan bersamaan dengan batch. Situs valid TIDAK dicek ulang otomatis;
    # yang dikerjakan: permintaan "Cek semua link" dulu, lalu memberi label situs online baru (pola Indonesia di depan)
    sem, rc = asyncio.Semaphore(RECHECK_CONCURRENCY), state["recheck"]
    while True:
        if recheck_queue:
            due = recheck_queue[:RECHECK_CONCURRENCY * 3]; del recheck_queue[:len(due)]
        else:
            if rc["running"]:
                rc["running"] = False; note(f"Cek semua link selesai: {rc['total']} link dicek ulang")
            due = [r[0] for r in db.execute(f"SELECT domain FROM sites WHERE {UNLABELED} ORDER BY indo_hint DESC LIMIT ?",
                                            (RECHECK_CONCURRENCY * 3,))]
        if not due:
            await asyncio.sleep(20); continue
        await asyncio.gather(*(check_one(app.state.browser, d, sem) for d in due), return_exceptions=True)
        if rc["running"]:
            rc["done"] += len(due); changed()


@asynccontextmanager
async def lifespan(_):
    db.execute("UPDATE sites SET status='pending' WHERE status='checking'")  # batch terputus saat restart
    db.execute("UPDATE batches SET finished=started WHERE finished IS NULL"); db.commit()
    # situs yang dulu dicap diblokir karena tulisan "anti internet positif" dicek ulang dengan detektor yang sudah diperbaiki
    recheck_queue.extend(d for (d,) in db.execute(
        "SELECT domain FROM sites WHERE status='blocked' AND komdigi=0 AND manual IS NULL AND last_checked IS NOT NULL"))
    if KOMDIGI_DB.exists():
        state["komdigi_updated"] = KOMDIGI_DB.stat().st_mtime
    async with async_playwright() as p:
        app.state.browser = await js.launch(p, args=["--disable-dev-shm-usage"])
        tasks = [asyncio.create_task(f) for f in (auto_loop(), recheck_loop(), daily_loop())]
        yield
        for t in tasks:
            t.cancel()


def auth(c: HTTPBasicCredentials = Depends(HTTPBasic())):
    if not secrets.compare_digest(c.password.encode(), PASSWORD.encode()):
        raise HTTPException(401, headers={"WWW-Authenticate": "Basic"})


app = FastAPI(lifespan=lifespan, dependencies=[Depends(auth)], docs_url=None, redoc_url=None)
COLS = ("domain,url,source,status,komdigi,final_url,title,score,keywords,screenshot,error,first_seen,last_checked,"
        "batch_id,manual,manual_at,kind,signals,kind_manual,region")


@app.get("/")
async def index():
    return FileResponse(Path(__file__).with_name("dashboard.html"))


@app.get("/api/state")
async def api_state():
    counts = dict(db.execute("SELECT status, COUNT(*) FROM sites GROUP BY status").fetchall())
    counts["pending"] = queue_size()
    counts["valid"] = db.execute(f"SELECT COUNT(*) FROM sites WHERE {VALID}").fetchone()[0]
    counts["unlabeled"] = db.execute(f"SELECT COUNT(*) FROM sites WHERE {UNLABELED}").fetchone()[0]
    counts["valid_indo"] = db.execute(f"SELECT COUNT(*) FROM sites WHERE {VALID} AND region='indo'").fetchone()[0]
    bid = state["batch"] or (db.execute("SELECT MAX(id) FROM batches").fetchone()[0])
    cells = [dict(r) for r in db.execute("SELECT domain, status FROM sites WHERE batch_id=? ORDER BY domain", (bid,))] if bid else []
    batches = [dict(r) | {"online": db.execute("SELECT COUNT(*) FROM sites WHERE batch_id=? AND status='online'",
                                               (r["id"],)).fetchone()[0]}
               for r in db.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 8")]
    return {"counts": counts, "running": state["batch"], "batch_id": bid, "cells": cells, "batches": batches,
            "next_auto": state["next_auto"], "komdigi_updated": state["komdigi_updated"], "log": log[:15],
            "batch_size": BATCH_SIZE, "now": time.time(), "queue_max": QUEUE_MAX,
            "discovery_paused": PAUSE_FLAG.exists(), "discovery_stopped": STOP_FLAG.exists(), "concurrency": CONCURRENCY + RECHECK_CONCURRENCY,
            "inflight": sorted(inflight.items(), key=lambda x: x[1]),
            "sent_n": db.execute("SELECT COUNT(*) FROM sent").fetchone()[0]}


# semua handler async: berjalan berurutan di event loop, aman untuk satu koneksi sqlite bersama
@app.get("/api/stream")
async def api_stream():
    async def events():
        ev = asyncio.Event(); waiters.add(ev)
        try:
            yield f"data: {json.dumps(await api_state())}\n\n"
            while True:
                try:
                    await asyncio.wait_for(ev.wait(), 15)
                except asyncio.TimeoutError:
                    pass  # tidak ada perubahan: tetap kirim data segar tiap 15 detik, sekaligus menjaga koneksi lewat nginx
                await asyncio.sleep(0.4); ev.clear()  # gabungkan perubahan yang datang beruntun
                yield f"data: {json.dumps(await api_state())}\n\n"
        finally:
            waiters.discard(ev)
    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/sites")
async def api_sites(status: str = "online", q: str = "", batch: int = 0, min_score: int = 0, page: int = 1, kind: str = "",
              region: str = ""):
    where, args = ["score >= ?", "domain LIKE ?"], [min_score, f"%{q}%"]
    if status == "valid":
        where.append(VALID)
    elif status == "all":
        where.append("status != 'removed'")
    else:
        where.append("status = ?"); args.append(status)
    if kind:
        where.append(f"{KIND} = ?"); args.append(kind)
    if region:
        where.append("region = ?"); args.append(region)
    if batch:
        where.append("batch_id = ?"); args.append(batch)
    w = " AND ".join(where)
    total = db.execute(f"SELECT COUNT(*) FROM sites WHERE {w}", args).fetchone()[0]
    rows = db.execute(f"SELECT {COLS} FROM sites WHERE {w} ORDER BY score DESC, last_checked DESC LIMIT 60 OFFSET ?",
                      args + [(page - 1) * 60]).fetchall()
    return {"total": total, "rows": [dict(r) for r in rows]}


@app.post("/api/request")
async def api_request():
    if batch_lock.locked():
        raise HTTPException(409, "Batch lain masih berjalan. Tunggu sampai selesai.")
    asyncio.create_task(run_batch("manual"))
    await asyncio.sleep(0.1)
    return {"ok": True}


@app.post("/api/discovery")
async def api_discovery(on: bool = Form(...)):
    if on:
        STOP_FLAG.unlink(missing_ok=True); note("Pencarian link baru dilanjutkan panitia.")
    else:
        STOP_FLAG.touch(); note("Pencarian link baru dihentikan panitia. Antrean yang ada tetap dicek.")
    changed()
    return {"stopped": STOP_FLAG.exists()}


@app.post("/api/check/{domain}")
async def api_check(domain: str):
    if not db.execute("SELECT 1 FROM sites WHERE domain=?", (domain,)).fetchone():
        raise HTTPException(404, "Domain tidak ada di database.")
    db.execute("UPDATE sites SET manual=NULL, manual_at=NULL WHERE domain=?", (domain,))  # cek ulang = kembali otomatis
    await check_one(app.state.browser, domain, asyncio.Semaphore(1))
    return dict(db.execute(f"SELECT {COLS} FROM sites WHERE domain=?", (domain,)).fetchone())


@app.post("/api/confirm/{domain}")
async def api_confirm(domain: str, status: str = Form(...)):
    if status not in ("online", "blocked", "offline", "removed"):
        raise HTTPException(400, "Status harus online, blocked, offline, atau removed.")
    now = time.time()
    n = db.execute("""UPDATE sites SET status=?, manual=?, manual_at=?,
                      komdigi=CASE WHEN ?='online' THEN 0 ELSE komdigi END,
                      last_online=CASE WHEN ?='online' THEN ? ELSE last_online END WHERE domain=?""",
                   (status, status, now, status, status, now, domain)).rowcount
    db.commit()
    if not n:
        raise HTTPException(404, "Domain tidak ada di database.")
    note(f"{domain} dihapus dari daftar" if status == "removed" else f"Konfirmasi manual: {domain} ditandai {status}")
    return dict(db.execute(f"SELECT {COLS} FROM sites WHERE domain=?", (domain,)).fetchone())


@app.post("/api/kind/{domain}")
async def api_kind(domain: str, kind: str = Form(...)):
    if kind not in ("judi", "artikel", "auto"):
        raise HTTPException(400, "Jenis harus judi, artikel, atau auto.")
    n = db.execute("UPDATE sites SET kind_manual=? WHERE domain=?", (None if kind == "auto" else kind, domain)).rowcount
    db.commit()
    if not n:
        raise HTTPException(404, "Domain tidak ada di database.")
    note(f"Konfirmasi manual: {domain} ditandai {'situs judi' if kind == 'judi' else 'artikel/bukan judi' if kind == 'artikel' else 'otomatis'}")
    return dict(db.execute(f"SELECT {COLS} FROM sites WHERE domain=?", (domain,)).fetchone())


@app.get("/links")
async def links_page():
    return FileResponse(Path(__file__).with_name("links.html"))


def entry_ok(u):
    """Syarat entri lomba: http/https, tanpa port, tanpa user/password, bukan IP/localhost, maks 300 karakter."""
    try:
        p = urlparse(u)
        if p.port or p.username or p.password or len(u) > 300 or p.scheme not in ("http", "https"):
            return False
        ipaddress.ip_address(p.hostname.strip("[]"))
        return False  # host berupa alamat IP
    except ValueError:  # bukan IP (atau port tidak sah, yang tertangkap di sini juga)
        return bool(p.hostname) and "." in p.hostname and p.hostname != "localhost" and ":" not in u.split("//", 1)[1].split("/")[0]
    except Exception:
        return False


assert entry_ok("https://slot88.com/daftar") and entry_ok("http://a.pages.dev/")
assert not any(map(entry_ok, ["https://1.2.3.4/", "https://x.com:8080/", "https://u:p@x.com/", "http://localhost/",
                              "ftp://x.com/", "https://x.com/" + "a" * 300, "https://[::1]/"]))


def valid_entries():
    out = {}  # domain -> link; satu entri per domain (www.x.com = x.com), agar tidak dihitung duplikat
    # terbaru dulu: duplikat dimenangkan yang lebih dulu submit, jadi temuan segar paling berharga
    for url, final in db.execute(f"SELECT url, final_url FROM sites WHERE {VALID} ORDER BY region='indo' DESC, first_seen DESC"):
        f = urlparse(final or "")
        # link temuan apa adanya (isi judi bisa di path tertentu), lalu domain tujuan pengalihan yang juga perlu diblokir
        for u in (url, f"{f.scheme}://{f.hostname}/" if f.hostname else ""):
            if u and entry_ok(u):
                out.setdefault(urlparse(u).hostname.removeprefix("www."), u)
    return out


@app.get("/links.txt")
async def links_txt():
    return Response("\n".join(valid_entries().values()) + "\n", media_type="text/plain; charset=utf-8")


@app.get("/api/entries")
async def api_entries():
    sent = dict(db.execute("SELECT host, at FROM sent").fetchall())
    return {"unsent": [u for h, u in valid_entries().items() if h not in sent],
            "sent": [dict(r) for r in db.execute("SELECT url, at FROM sent ORDER BY at DESC, url")],
            "recheck": state["recheck"] | {"now": time.time()}}


@app.post("/api/recheck-valid")
async def api_recheck_valid():
    rc = state["recheck"]
    if rc["running"]:
        raise HTTPException(409, "Pengecekan masih berjalan. Tunggu sampai selesai.")
    sent = {h for (h,) in db.execute("SELECT host FROM sent")}
    # hanya link yang belum dikirim: yang sudah dikirim tidak perlu dinilai ulang
    recheck_queue[:] = [d for d, u in db.execute(f"SELECT domain, url FROM sites WHERE {VALID} ORDER BY region='indo' DESC")
                        if (urlparse(u).hostname or d).removeprefix("www.") not in sent]
    rc.update(total=len(recheck_queue), done=0, started=time.time(), running=bool(recheck_queue))
    note(f"Cek semua link dimulai: {rc['total']} link")
    return rc


@app.post("/api/sent")
async def api_sent(urls: str = Form(...), undo: bool = Form(False)):
    pairs = [((urlparse(u).hostname or "").removeprefix("www."), u) for u in urls.split()]
    claimed = []
    if undo:
        db.executemany("DELETE FROM sent WHERE host=?", [(h,) for h, _ in pairs])
    else:
        now = time.time()
        for h, u in pairs:  # INSERT per baris: link yang sudah diklaim anggota lain tidak ikut diberikan
            if h and db.execute("INSERT OR IGNORE INTO sent VALUES (?,?,?)", (h, u, now)).rowcount:
                claimed.append(u)
    db.commit()
    changed()  # halaman link anggota tim lain langsung diperbarui
    return {"claimed": claimed}


@app.post("/api/add")
async def api_add(urls: str = Form(...)):
    return {"added": add_urls(urls.splitlines(), "manual")}


@app.get("/screenshots/{name}")  # lewat route agar ikut dilindungi password
async def shot(name: str):
    f = DATA / "screenshots" / Path(name).name
    return FileResponse(f) if f.is_file() else Response(status_code=404)


@app.get("/export.csv")
async def export():
    f = io.StringIO(); w = csv.writer(f)
    w.writerow(["domain", "url", "judul", "kata_kunci", "skor", "screenshot", "terakhir_online", "sumber", "konfirmasi_manual", "tanda_situs_judi"])
    for r in db.execute(f"SELECT * FROM sites WHERE {VALID} ORDER BY score DESC"):
        w.writerow([r["domain"], r["final_url"] or r["url"], r["title"], r["keywords"], r["score"], r["screenshot"],
                    time.strftime("%Y-%m-%d %H:%M", time.localtime(r["last_online"])), r["source"],
                    "ya" if r["manual"] == "online" or r["kind_manual"] == "judi" else "", r["signals"]])
    return Response(f.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=judol_{time.strftime('%Y%m%d_%H%M')}.csv"})
