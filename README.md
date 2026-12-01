# Judol Monitor

Dashboard yang tiap 5 menit mengambil 100 link judi online baru, mengecek apakah masih online, mengambil screenshot sebagai bukti, dan menyiapkan daftar CSV untuk diajukan ke Komdigi. Panitia juga bisa menekan tombol **Ambil 100 link sekarang** kapan saja.

## Sumber link

| Sumber | Isi | Kapan |
|---|---|---|
| urlscan.io | Halaman berjudul judi yang baru di-scan orang, termasuk situs `go.id`, `ac.id`, `sch.id`, `desa.id`, `or.id` yang diretas | dirotasi tiap batch |
| Bing | Situs judi yang sedang tampil di hasil pencarian Indonesia | dirotasi tiap batch |
| crt.sh | Domain baru yang memasang sertifikat SSL dengan kata gacor, maxwin, togel, dst. | dirotasi tiap batch |
| HaGeZi gambling list | Blocklist judi yang dirawat aktif, disaring ke pola nama judol Indonesia | tiap hari |
| Manual | Link yang ditempel panitia di dashboard | langsung masuk antrean (prioritas tertinggi) |

Daftar resmi **trustpositif Komdigi** (~10 juta domain) diunduh tiap hari. Domain yang sudah ada di sana langsung ditandai *Sudah diblokir* dan tidak memakan jatah 100 link per batch.

## Deploy di aaPanel (tanpa Docker)

Butuh VPS Ubuntu/Debian minimal 2 vCPU dan 4 GB RAM, karena Chromium cukup berat.

1. **Upload folder** ini ke `/www/wwwroot/judol` lewat File Manager aaPanel.

2. **Buka Terminal aaPanel** (sebagai root):
   ```bash
   cd /www/wwwroot/judol
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   .venv/bin/playwright install --with-deps chromium   # pasang Chromium + library sistemnya
   cp .env.example .env && nano .env                    # isi ADMIN_PASSWORD dan URLSCAN_API_KEY
   ```

3. **App Store → Python Project Manager → Add project:**
   - Path: `/www/wwwroot/judol`
   - Python: pilih yang ada di `.venv` (atau versi 3.10+)
   - Framework / start: **command line**, isi
     `/www/wwwroot/judol/.venv/bin/uvicorn app:app --host 127.0.0.1 --port 8000`
   - Port: `8000`, centang *start on boot*

   Penting: **jangan pakai lebih dari 1 worker** (jangan pakai gunicorn `-w 4`). Penjadwal batch berjalan di dalam proses, jadi 4 worker berarti 4 batch sekaligus.

4. **Website → Add site** dengan domain kamu, lalu **Reverse proxy** ke `http://127.0.0.1:8000`. Aktifkan **SSL (Let's Encrypt)** di tab SSL.

5. Buka domainnya. Login dengan username bebas dan password dari `ADMIN_PASSWORD`.

Data (database, screenshot, daftar Komdigi) tersimpan di `data/`. Backup folder itu saja.

### Kalau aaPanel tidak punya Python Project Manager

Pakai systemd:
```bash
cat > /etc/systemd/system/judol.service <<'EOF'
[Unit]
Description=Judol Monitor
After=network.target
[Service]
WorkingDirectory=/www/wwwroot/judol
ExecStart=/www/wwwroot/judol/.venv/bin/uvicorn app:app --host 127.0.0.1 --port 8000
Restart=always
[Install]
WantedBy=multi-user.target
EOF
systemctl enable --now judol
journalctl -u judol -f      # lihat log
```

## Pengaturan (`.env`)

| Variabel | Default | Arti |
|---|---|---|
| `ADMIN_PASSWORD` | wajib | password dashboard |
| `URLSCAN_API_KEY` | kosong | sangat disarankan; tanpa ini urlscan cepat kena limit |
| `BATCH_SIZE` | 100 | jumlah link per batch |
| `BATCH_MIN` | 5 | jarak batch otomatis (menit) |
| `RECHECK_MIN` | 15 | situs yang masih online dicek ulang tiap sekian menit |
| `CONCURRENCY` | 10 | jumlah browser tab paralel; turunkan ke 5 kalau RAM 2 GB |
| `RECHECK_CONCURRENCY` | 10 | tab terpisah untuk memberi label dan cek ulang situs online, jalan bersamaan dengan batch. Total tab = `CONCURRENCY` + `RECHECK_CONCURRENCY` |
| `QUEUE_MAX` | 40000 | batas link di antrean; kalau penuh, pencarian dijeda sampai antrean habis (link manual tetap diterima) |

Query pencarian dan kata kunci skor ada di `judol_scanner.py` (`QUERIES`, `BING_QUERIES`, `CRTSH_WORDS`, `KEYWORDS`, `MIN_SCORE`).
Script CLI `judol_scanner.py` masih bisa dipakai terpisah.

## Status

- **Masih online**: bisa diakses dan belum ada di trustpositif. Ini target pengajuan.
- **Sudah diblokir**: ada di trustpositif, atau yang tampil halaman blokir ISP.
- **Offline**: tidak merespons atau error.
- **Antre**: belum dicek.

**Lihat link valid (.txt)** (`/links`) menampilkan semua link valid satu per baris, dengan tombol salin dan unduh. Versi teks mentahnya ada di `/links.txt`.

**Konfirmasi manual**: di situs berstatus *Offline*, panitia bisa menandai hasil cek sendiri: *Masih online*, *Sudah diblokir*, atau *Offline*. Tanda manual tidak ditimpa cek otomatis, kecuali situs itu masuk daftar trustpositif. Tombol **Cek ulang** menghapus tanda manual dan kembali ke hasil otomatis.

**Unduh daftar untuk Komdigi** dan `/links.txt` berisi situs *Masih online* yang belum ada di trustpositif, dengan skor 15 ke atas atau sudah dikonfirmasi online secara manual. Periksa screenshot sebelum mengirim, karena sebagian adalah situs sah yang diretas (pemiliknya korban).
