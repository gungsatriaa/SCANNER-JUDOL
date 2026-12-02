"""Judol scanner: cari URL situs judi online dari urlscan.io, cek masih online, capture screenshot, beri skor keyword.

Pakai:
  python judol_scanner.py                                  # semua QUERIES + crt.sh, 500 per query
  python judol_scanner.py -q 'page.title:"slot gacor"' -n 2000
  python judol_scanner.py -f urls.txt                      # sumber lain: file berisi 1 URL per baris
  python judol_scanner.py --recheck                        # cek ulang domain yang sudah pernah dicek
Opsional: export URLSCAN_API_KEY=... (akun gratis, limit lebih besar & history > 30 hari)
Output: output/<timestamp>/results.csv, report.html, screenshots/*.png, untuk_komdigi.csv
"""
import argparse, asyncio, csv, html, os, re, time
from pathlib import Path
from urllib.parse import urlparse

import requests
from playwright.async_api import async_playwright

KEYWORDS = ["judi", "slot", "gacor", "togel", "maxwin", "rtp", "deposit", "withdraw", "casino", "kasino",
            "sbobet", "poker", "taruhan", "bandar", "jackpot", "scatter", "pragmatic", "pg soft", "toto",
            "daftar", "link alternatif", "bonus new member", "parlay", "sportsbook", "live casino", "zeus"]


QUERIES = ['page.title:"judi online"', 'page.title:"slot gacor"', 'page.title:"slot online"', 'page.title:togel',
           'page.title:maxwin', 'page.title:"situs slot"', 'page.title:"link alternatif"', 'page.title:"bandar togel"',
           'page.title:"slot88"', 'page.title:"rtp slot"', 'page.title:"bonus new member"', 'page.title:sbobet',
           'page.title:"agen slot"', 'page.title:"slot deposit"', 'page.title:"toto macau"', 'page.title:"live casino"',
           'page.title:"situs toto"', 'page.title:"slot thailand"', 'page.title:"mahjong ways"', 'page.title:"scatter hitam"',
           'page.title:"slot dana"', 'page.title:"slot qris"', 'page.title:"judi bola"', 'page.title:parlay',
           'page.title:"situs gacor"', 'page.title:"togel online"', 'page.title:"bandar slot"', 'page.title:"link slot"',
           'page.title:"slot pulsa"', 'page.title:"rtp live"', 'page.title:"daftar slot"', 'page.title:"slot resmi"',
           # situs pemerintah/kampus/sekolah yang diretas & disisipi judol
           *[f'page.domain:{t} AND page.title:(slot OR gacor OR togel OR maxwin OR toto)'
             for t in ("go.id", "ac.id", "sch.id", "desa.id", "or.id")]]
BING_QUERIES = ["situs slot gacor", "slot gacor maxwin hari ini", "link alternatif slot88", "bandar togel online terpercaya",
                "situs toto 4d", "slot deposit dana 5000", "rtp slot live hari ini", "situs judi bola parlay",
                "bonus new member 100 slot", "slot thailand gacor", "mahjong ways 2 gacor", "situs slot qris",
                "slot pragmatic play gacor", "situs slot resmi terpercaya", "agen judi online", "togel macau hari ini", "link daftar sbobet",
                "situs toto slot", "scatter hitam mahjong", "slot depo 10k", "situs slot luar negeri", "slot server kamboja",
                "link slot gacor terbaru", "bandar togel hongkong", "situs slot via pulsa tanpa potongan", "login slot88",
                "daftar akun slot vip", "situs judi bola resmi", "agen sbobet terpercaya", "slot777 gacor", "situs toto 4d resmi"]
BING_SKIP = re.compile(r"(google|apkpure|youtube|facebook|instagram|tiktok|wikipedia|twitter|x\.com|reddit|linkedin|"
                       r"detik|kompas|tribunnews|liputan6|cnnindonesia|bing|microsoft|komdigi|kominfo)\.", re.I)
JUDOL_RE = re.compile(r"gacor|slot|togel|maxwin|judi|toto|sbobet|zeus|olympus|mahjong|scatter|bandar|taruhan|parlay|"
                      r"hoki|cuan|jitu|qq|pulsa|dana|ovo|gopay|rtp|4d", re.I)  # pola khas judol Indonesia
# pola khas judol Indonesia di nama domain (bukan istilah generik seperti slot/casino yang dipakai situs global)
INDO_DOMAIN_RE = re.compile(r"gacor|togel|toto|maxwin|judi|bandar|taruhan|hoki|cuan|jitu|pulsa|dana|gopay|qris|"
                            r"rtp|4d|slot88|\.id$|indo|jakarta|bali|jawa|sumatra|garuda|naga|raja|ratu", re.I)  # bukan zeus/olympus: dipakai global
# tanda situs menyasar Indonesia di isi halaman: Rupiah, bank/e-wallet lokal, dan istilah promosi berbahasa Indonesia
INDO_TEXT_RE = re.compile(r"\brp\.? ?\d|\bidr\b|qris|\bdana\b|\bovo\b|gopay|linkaja|\bbca\b|\bbri\b|\bbni\b|mandiri|"
                          r"telkomsel|\bpulsa\b|gacor|togel|maxwin|terpercaya|hari ini|daftar sekarang|situs resmi|"
                          r"terbaik|terbaru|gampang menang|link alternatif|bonus new member|indonesia")


INDO_WORDS = {"yang", "dan", "untuk", "dengan", "dari", "ini", "anda", "kami", "dalam", "bisa", "akan", "tidak", "atau", "juga"}


def region(text, domain=""):
    t = text.lower()
    hits = set(INDO_TEXT_RE.findall(t))
    words = INDO_WORDS & set(re.findall(r"[a-z]+", t))  # bahasa Indonesia, untuk halaman berbentuk tulisan
    if domain.endswith(".my") or re.search(r"malaysia|\bmyr\b|\brm ?\d", t):  # bahasa Melayu mirip, tapi sasarannya Malaysia
        return "global"
    return "indo" if len(hits) >= 3 or len(words) >= 6 or domain.endswith(".id") else "global"


HAGEZI_URL = "https://raw.githubusercontent.com/hagezi/dns-blocklists/main/wildcard/gambling-onlydomains.txt"
CRTSH_WORDS = ["gacor", "maxwin", "togel", "slot88", "slotgacor", "judionline", "toto4d", "sbobet",
               "slot777", "situstoto", "bandartogel", "jpslot", "hoki88", "mahjong", "scatter", "zeus88", "rtpslot",
               "slotdana", "slotqris", "jitu4d", "totomacau", "judibola", "parlay", "slotpulsa", "agenslot"]
MIN_SCORE = 15  # ambang skor untuk masuk daftar pengajuan Komdigi

BLOCK_MARKERS = ["trustpositif", "internetpositif", "konten terlarang", "internet positif", "aduankonten"]


# --- membedakan situs judi sungguhan dari artikel/blog yang sekadar membahas judi ---
PAYMENT_RE = re.compile(r"\b(qris|dana|ovo|gopay|linkaja|shopeepay|bca|bri|bni|mandiri|cimb|pulsa|e-?wallet)\b")
PROVIDER_RE = re.compile(r"pragmatic|pg ?soft|habanero|joker ?123|spadegaming|microgaming|playtech|cq9|jili|live22|"
                         r"idn ?(?:slot|poker|live)|sbobet|nolimit ?city|yggdrasil|fachai|top ?trend")
OPERATOR_RE = re.compile(r"minimal deposit|min(?:imal)? depo|bonus new member|link alternatif|situs resmi|rtp live|"
                         r"withdraw|\bwd\b|live ?chat|customer service|cs 24|daftar sekarang|login sekarang|klaim bonus")
BLOG_RE = re.compile(r"recent posts|posted on|leave a reply|tinggalkan balasan|baca juga|read more|baca selengkapnya|"
                     r"artikel terkait|related posts|postingan terbaru|komentar terbaru|diterbitkan|penulis:")
ANTI_RE = re.compile(r"bahaya|dampak|kecanduan|menjauh|berhenti|rehabilitasi|ditangkap|polisi|pemberantasan|satgas|"
                     r"jerat hukum|pidana|korban judi|cara berhenti")
PAGE_FEATURES_JS = """() => {
  const label = e => [e.innerText, e.value, e.title, e.getAttribute('aria-label'),
                      ...[...e.querySelectorAll('img')].map(i => i.alt)].filter(Boolean).join(' ').trim().toLowerCase();
  const cta = [...document.querySelectorAll('a,button,input[type=submit],input[type=button]')].filter(e => {
    const t = label(e), h = (e.getAttribute('href') || '').toLowerCase();
    // teks harus persis tombol aksi; link harus menuju halaman daftar/login, bukan artikel yang judulnya memuat kata itu
    return /^(daftar|login|masuk|register|sign ?up|join|join now|daftar sekarang|login sekarang|daftar disini|login disini|daftar & login|login & daftar|daftar akun|login alternatif)$/.test(t.replace(/\\s+/g, ' '))
        || /\\/(daftar|register|signup|sign-up|login)(\\/|\\?|\\.|#|$)/.test(h);
  }).length;
  return {password: !!document.querySelector('input[type=password]'), cta,
          articles: document.querySelectorAll('article').length,
          comments: !!document.querySelector('#comments,.comments-area,#respond,.comment-form,.comment-list'),
          og_article: (document.querySelector('meta[property="og:type"]') || {}).content === 'article'};
}"""


def classify(text, f, domain=""):
    """Kembalikan (jenis, tanda): jenis = judi | artikel | meragukan | bukan."""
    t = text.lower()
    pay = sorted(set(PAYMENT_RE.findall(t)))
    prov = sorted({m.replace(" ", "") for m in PROVIDER_RE.findall(t)})
    op_words = sorted(set(OPERATOR_RE.findall(t)))
    blog_words, anti = sorted(set(BLOG_RE.findall(t))), sorted(set(ANTI_RE.findall(t)))
    op = (3 * f["password"] + 2 * min(f["cta"], 3) + min(len(pay), 3) + min(len(prov), 3) + min(len(op_words), 3))
    blog = (2 * (f["articles"] >= 2) + 2 * (f["articles"] >= 5) + 2 * f["comments"] + f["og_article"] + min(len(blog_words), 3) + min(len(anti), 3))
    signs = ([f"form login"] if f["password"] else []) + ([f"tombol daftar/login ({f['cta']})"] if f["cta"] else []) \
        + ([f"pembayaran: {', '.join(pay[:4])}"] if pay else []) + ([f"provider: {', '.join(prov[:4])}"] if prov else []) \
        + ([f"istilah: {', '.join(op_words[:3])}"] if op_words else []) \
        + ([f"ciri artikel: {', '.join(blog_words[:3] + anti[:3])}"] if blog_words or anti else [])
    if op >= 5 and op > blog:
        kind = "judi"
    elif blog >= 3 and blog >= op:
        kind = "artikel"
    elif op >= 3:
        kind = "meragukan"
    else:
        kind = "bukan"
    # halaman promosi yang menyamar (mis. "ulasan APK") tanpa tombol daftar: serahkan ke panitia, jangan dibuang
    if kind == "bukan" and JUDOL_RE.search(domain) and len(score(text)[0]) >= 2:
        kind = "meragukan"; signs.append("nama domain berpola judol")
    return kind, "; ".join(signs)


def is_block_page(text):
    # halaman blokir ISP itu pendek; situs judi lengkap sering menulis "anti internet positif" dan jangan dikira diblokir
    return len(text) < 2500 and any(m in text.lower() for m in BLOCK_MARKERS)


def score(text):
    t = text.lower()
    hits = [k for k in KEYWORDS if k in t]
    return hits, round(len(hits) / len(KEYWORDS) * 100)


def from_urlscan(query, n):
    headers = {"API-Key": os.environ["URLSCAN_API_KEY"]} if os.environ.get("URLSCAN_API_KEY") else {}
    urls, search_after = {}, None
    while len(urls) < n:
        params = {"q": query, "size": min(100, n - len(urls))}
        if search_after:
            params["search_after"] = search_after
        r = requests.get("https://urlscan.io/api/v1/search/", params=params, headers=headers, timeout=30)
        if r.status_code == 429:
            print("rate limit urlscan, berhenti dulu"); break
        r.raise_for_status()
        res = r.json().get("results", [])
        if not res:
            break
        for x in res:
            dom = x["page"].get("domain") or urlparse(x["page"]["url"]).hostname
            urls.setdefault(dom, x["page"]["url"])  # dedupe per domain
        search_after = ",".join(map(str, res[-1]["sort"]))
    return list(urls.values())[:n]


def from_crtsh(word):
    # Certificate Transparency: semua domain yang pernah dapat sertifikat SSL dengan kata ini
    try:
        r = requests.get("https://crt.sh/", params={"q": f"%{word}%", "output": "json"}, timeout=120,
                         headers={"User-Agent": "curl/8"})  # crt.sh menjawab 404 untuk UA python-requests
        r.raise_for_status()
        names = {n.strip().lstrip("*.").lower() for x in r.json() for n in x["name_value"].split()}
        return ["https://" + n for n in names if word in n and "." in n]
    except Exception as e:  # crt.sh sering timeout/502, lewati saja
        print(f"crt.sh '{word}' gagal: {e}")
        return []


def from_bing(query):
    # hasil pencarian Bing halaman 1 (Bing mengabaikan paginasi untuk permintaan non-browser): situs yang sedang di-SEO
    r = requests.get("https://www.bing.com/search", params={"q": query, "setlang": "id", "cc": "ID"}, timeout=30,
                     headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                                            "(KHTML, like Gecko) Chrome/130.0 Safari/537.36", "Accept-Language": "id-ID"})
    r.raise_for_status()
    urls = re.findall(r"<cite>(https?://[^<\s]+)", r.text)  # link <h2> berupa redirect bing, <cite> berisi URL asli
    return [html.unescape(u) for u in urls if not BING_SKIP.search(urlparse(u).hostname or "")]


def from_hagezi():
    # blocklist gambling HaGeZi (dirawat aktif), disaring ke domain berpola judol Indonesia
    r = requests.get(HAGEZI_URL, timeout=120)
    r.raise_for_status()
    return ["https://" + d for d in r.text.split() if not d.startswith("#") and JUDOL_RE.search(d)]


CF_JS = """() => /just a moment|attention required|tunggu sebentar|sebentar\\.\\.\\.|checking your browser|verify you are human|memverifikasi/i
  .test(document.title + ' ' + (document.body ? document.body.innerText.slice(0, 600) : ''))
  || !!document.querySelector('#challenge-form,#cf-challenge-running,iframe[src*="challenges.cloudflare.com"]')"""


async def launch(pw, **kw):
    try:  # Chromium penuh (headless mode baru) lebih mirip browser biasa, lebih sering lolos tantangan otomatis Cloudflare
        return await pw.chromium.launch(channel="chromium", **kw)
    except Exception:
        return await pw.chromium.launch(**kw)  # server yang hanya punya headless shell


async def check(browser, url, shots, sem):
    async with sem:
        row = {"url": url, "domain": urlparse(url).hostname, "online": False, "blocked": False, "status": "", "final_url": "",
               "title": "", "judi_score": 0, "keywords": "", "kind": "", "signals": "", "region": "", "screenshot": "", "error": ""}
        ctx = await browser.new_context(viewport={"width": 1280, "height": 800}, ignore_https_errors=True,
                                        locale="id-ID", timezone_id="Asia/Jakarta",
                                        user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                                                   "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")
        page = await ctx.new_page()
        try:
            resp = await page.goto(url, timeout=45000, wait_until="load")  # tunggu gambar, CSS, dan script selesai
            try:
                await page.wait_for_load_state("networkidle", timeout=10000)  # lalu tunggu request susulan tenang
            except Exception:
                pass  # situs dengan polling/live chat tidak pernah benar-benar idle
            await page.wait_for_timeout(3000)  # animasi dan redirect JS
            cf = await page.evaluate(CF_JS)
            for _ in range(10):  # tantangan otomatis Cloudflare biasanya selesai sendiri dalam 5-15 detik
                if not cf:
                    break
                await page.wait_for_timeout(2000)
                cf = await page.evaluate(CF_JS)
            if not cf and page.url != url:
                try:
                    await page.wait_for_load_state("load", timeout=15000)  # halaman asli setelah lolos tantangan
                except Exception:
                    pass
            row["status"] = resp.status if resp else ""
            # lolos tantangan Cloudflare = situs online walau respons pertamanya 403/503
            row["online"] = bool(resp and (resp.status < 400 or (resp.status in (403, 503) and not cf)))
            row["final_url"] = page.url
            row["title"] = (await page.title())[:200]
            text = row["title"] + " " + await page.inner_text("body")
            row["blocked"] = is_block_page(text)
            row["online"] = row["online"] and not row["blocked"]
            hits, row["judi_score"] = score(text)
            row["keywords"] = ", ".join(hits)
            row["kind"], row["signals"] = classify(text, await page.evaluate(PAGE_FEATURES_JS), row["domain"] or "")
            row["region"] = region(text, row["domain"] or "")
            if cf:  # masih tertahan tantangan interaktif (centang "saya manusia"): situsnya hidup, isinya perlu dilihat manusia
                row["online"], row["kind"] = True, "meragukan"
                row["signals"] = "tertahan verifikasi Cloudflare, buka manual untuk menilai isinya"
            fn = shots / (re.sub(r"[^\w.-]", "_", row["domain"] or "x") + ".jpg")
            await page.screenshot(path=str(fn), type="jpeg", quality=60)  # jpeg ~5x lebih kecil dari png
            row["screenshot"] = f"screenshots/{fn.name}"
        except Exception as e:
            row["error"] = str(e).splitlines()[0][:200]
        finally:
            await ctx.close()
        print(f"[{'BLOCKED' if row['blocked'] else 'ONLINE ' if row['online'] else 'OFFLINE'}] score={row['judi_score']:>3} {url}")
        return row


def write_report(rows, out):
    good = [r for r in rows if r["online"] and r["judi_score"] >= MIN_SCORE]
    with open(out / "untuk_komdigi.csv", "w", newline="") as f:
        w = csv.writer(f); w.writerow(["domain", "url", "judul", "kata_kunci", "screenshot", "dicek"])
        w.writerows([r["domain"], r["final_url"] or r["url"], r["title"], r["keywords"], r["screenshot"],
                     out.name] for r in sorted(good, key=lambda r: -r["judi_score"]))
    print(f"{len(good)} situs online & skor >= {MIN_SCORE} -> {out}/untuk_komdigi.csv")
    cards = "".join(
        f"<div class=c><a href='{html.escape(r['url'])}' rel=noreferrer>{html.escape(r['domain'] or '')}</a>"
        f"<p><b>{'BLOCKED' if r['blocked'] else 'ONLINE' if r['online'] else 'OFFLINE'}</b> {r['status']} · skor {r['judi_score']}<br>"
        f"{html.escape(r['title'])}<br><small>{html.escape(r['keywords'] or r['error'])}</small></p>"
        + (f"<img loading=lazy src='{r['screenshot']}'>" if r["screenshot"] else "") + "</div>"
        for r in sorted(rows, key=lambda r: (-r["online"], -r["judi_score"])))
    (out / "report.html").write_text(
        "<meta charset=utf-8><title>Judol Report</title><style>body{font-family:sans-serif;display:grid;"
        "grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:12px;padding:12px}.c{border:1px solid #ccc;"
        f"padding:8px}}img{{width:100%}}</style><h2 style='grid-column:1/-1'>{sum(r['online'] for r in rows)}/"
        f"{len(rows)} online, {sum(r['blocked'] for r in rows)} diblokir</h2>{cards}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-q", "--query", action="append", help="query urlscan.io (boleh berulang); default: QUERIES")
    ap.add_argument("-n", "--limit", type=int, default=500, help="maks URL per query urlscan")
    ap.add_argument("-f", "--file", help="file URL (1 per baris) sebagai pengganti urlscan/crt.sh")
    ap.add_argument("--no-crtsh", action="store_true", help="jangan ambil dari crt.sh")
    ap.add_argument("--recheck", action="store_true", help="cek ulang domain yang sudah ada di output/ sebelumnya")
    ap.add_argument("-c", "--concurrency", type=int, default=10)
    a = ap.parse_args()

    if a.file:
        urls = [l.strip() for l in open(a.file) if l.strip()]
    else:
        urls = []
        for q in a.query or QUERIES:
            found = from_urlscan(q, a.limit); print(f"urlscan {q}: {len(found)}"); urls += found
        if not a.no_crtsh and not a.query:
            for w in CRTSH_WORDS:
                found = from_crtsh(w); print(f"crt.sh {w}: {len(found)}"); urls += found
    urls = [u if u.startswith("http") else "http://" + u for u in urls]
    seen = set() if a.recheck else {r["domain"] for f in Path("output").glob("*/results.csv")
                                    for r in csv.DictReader(open(f))}
    uniq = {}
    for u in urls:
        d = urlparse(u).hostname
        if d and d not in seen:
            uniq.setdefault(d, u)
    urls = list(uniq.values())
    print(f"{len(urls)} domain baru untuk dicek ({len(seen)} sudah pernah dicek, dilewati)")
    if not urls:
        return
    out = Path("output") / time.strftime("%Y%m%d-%H%M%S")
    (out / "screenshots").mkdir(parents=True)
    rows = []
    with open(out / "results.csv", "w", newline="") as f:
        w = None
        async with async_playwright() as p:
            browser = await launch(p)
            sem = asyncio.Semaphore(a.concurrency)
            for i, t in enumerate(asyncio.as_completed([check(browser, u, out / "screenshots", sem) for u in urls]), 1):
                row = await t; rows.append(row)
                if not w:
                    w = csv.DictWriter(f, fieldnames=row.keys()); w.writeheader()
                w.writerow(row); f.flush()  # simpan langsung, aman kalau proses terhenti
                if i % 50 == 0:
                    print(f"--- {i}/{len(urls)} selesai, {sum(r['online'] for r in rows)} online ---")
            await browser.close()
    write_report(rows, out)
    print(f"Selesai: {out}/results.csv dan {out}/report.html")


if __name__ == "__main__":
    assert score("SLOT GACOR maxwin")[0] == ["slot", "gacor", "maxwin"]  # self-check
    nf = {"password": False, "cta": 0, "articles": 0, "comments": False, "og_article": False}
    assert classify("Slot gacor deposit QRIS DANA pragmatic pg soft bonus new member", nf | {"password": True, "cta": 2})[0] == "judi"
    assert classify("Menjauh dari judi online: bahaya kecanduan. Recent Posts. Baca juga", nf | {"articles": 3})[0] == "artikel"
    assert classify("zorototo APK download slot togel resmi", nf, "zorototo11.com")[0] == "meragukan"
    assert classify("Default Web Site Page", nf, "zorototo434jpx.site")[0] == "bukan"
    assert is_block_page("Maaf, konten terlarang ini tidak dapat kami tampilkan. trustpositif.kominfo.go.id")
    assert not is_block_page("MEME4D situs judi online anti internet positif. " + "slot gacor deposit qris " * 200)
    assert region("Slot gacor deposit QRIS DANA min Rp 10.000") == "indo" and region("Welcome bonus 200 free spins EUR") == "global"
    assert region("Judi online yang populer dan mudah untuk pemula, dengan fitur dari kami, anda bisa main") == "indo"
    assert region("Casino Zeus online: sports betting and online casino with welcome bonus") == "global"
    assert region("Platform judi online terbaik Malaysia, deposit RM 10 untuk anda dan kami yang", "samurai88.my") == "global"
    asyncio.run(main())
