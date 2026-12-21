# Catatan Reproducibility (Uji Fresh Clone)

Fresh clone menguji bahwa proyek bisa dijalankan hanya dari repo GitHub, tanpa file tambahan
dari laptop lain.

## Langkah

1. Clone ke folder baru dan checkout commit yang akan dikumpulkan:
   ```powershell
   git clone https://github.com/jeffrymalik/eai-final-01.git eai-fresh
   cd eai-fresh
   git checkout <SHA>
   ```
2. Buat konfigurasi lokal:
   ```powershell
   Copy-Item .env.example .env        # macOS/Linux: cp .env.example .env
   ```
3. Jalankan dengan nama project Compose baru agar volume lama tidak ikut terbaca. Jika stack
   utama sedang jalan, hentikan dulu dengan `docker compose stop` (bukan `down -v`), karena
   port-nya sama:
   ```powershell
   docker compose -p kantin-fresh config --quiet
   docker compose -p kantin-fresh up -d --build
   docker compose -p kantin-fresh ps
   ```
4. Tunggu sampai siap (keduanya HTTP 200):
   ```powershell
   curl.exe -s http://localhost:8001/health/ready
   curl.exe -s http://localhost:8002/health/ready
   ```
5. Selesaikan satu transaksi penuh di UI A (http://localhost:3000) dan UI B
   (http://localhost:3001), lalu telusuri `correlation_id`:
   ```powershell
   docker compose -p kantin-fresh logs app-a app-b | Select-String "<correlation_id>"
   ```
6. Jalankan test (lihat README bagian Test), termasuk satu uji broker nyata (`-m integration`).
7. Jeda worker di UI B, buat pesanan baru (tetap `PENDING`), lalu lanjutkan worker
   (pesanan menjadi `ACCEPTED`).
8. Kirim duplikat dan pastikan porsi hanya berkurang sekali:
   ```powershell
   docker compose -p kantin-fresh exec app-b python -m app.publish_test MN-001:2 --copies 3
   ```
9. Restart aplikasi, pastikan data tetap ada:
   ```powershell
   docker compose -p kantin-fresh restart app-a app-b
   ```
10. Kafka replay dengan group dan read model baru:
    ```powershell
    docker compose -p kantin-fresh exec app-a python -m app.replay
    docker compose -p kantin-fresh exec app-a python -m app.replay --show
    ```
11. Bersihkan stack uji (aman karena project terpisah):
    ```powershell
    docker compose -p kantin-fresh down -v
    ```

## Hasil uji

| Item | Nilai |
|---|---|
| Tanggal | 2026-12-21 |
| OS | Windows 11 Home Single Language (build 26300) |
| Docker / Compose | 29.9.3 / v5.7.0 |
| Python (test dari host) | 3.14.8 |
| Commit SHA | `27bb6d6d0876456192f55e9072e45e88de5dfa3f` |
| Project Compose | `kantin-fresh` (volume terpisah dari stack utama) |

| Langkah | Hasil |
|---|---|
| 1–2 Clone dan `.env` | ✅ clone ke folder baru, `.env` dari `.env.example`, `compose config --quiet` exit 0 |
| 3–4 Startup | ✅ `up -d --build` 14 s, `/health/ready` A dan B 200 setelah 8 s, seed terbentuk otomatis (22 menu, akun demo) |
| 5 Transaksi penuh | ✅ `PENDING → ACCEPTED v1 → PREPARING v2 → READY v3 → PICKED_UP v4` terlihat di A; `correlation_id` sama di A dan B dan muncul di log `app-a` (8 baris) dan `app-b` (10 baris) |
| 6 Test | ✅ A 39 passed (2 skipped), B 37 passed (4 skipped); integrasi broker nyata A 2 passed, B 4 passed |
| 7 Pause/resume worker | ✅ worker `PAUSED`, pesanan baru tetap `PENDING`, 1 pesan menunggu di `dapur.prepare-order`; setelah resume menjadi `ACCEPTED` |
| 8 Duplikat | ✅ command yang sama dikirim 3x, porsi MN-001 20 → 18 (berkurang sekali) |
| 9 Restart | ✅ `restart app-a app-b`: A `orders` 2 / `outbox_command` 2, B `kitchen_order` 3 / `inbox` 3 / `outbox_event` 6, sama sebelum dan sesudah |
| 10 Replay | ✅ group `pemesanan-a-replay-20261221`: 6 event baru, 0 duplikat, 0 invalid, 3 pesanan di read model replay; DB utama A tidak disentuh |
| Akses tidak berwenang | ✅ `POST /v1/operator/worker/pause` dengan token mahasiswa atau tanpa token ditolak 401 |

Catatan:
- Langkah 5, 7, dan 10 dijalankan lewat REST API yang sama dengan yang dipakai UI (login,
  pesan, ubah status), bukan lewat klik di browser.
- Image dasar dan layer build sudah ada di cache Docker saat uji, jadi waktu build tidak termasuk
  download. Di perangkat baru, build pertama butuh internet dan lebih lama.
- Port 3000, 3001, 8001, 8002, 15672, dan 50051 harus kosong; stack utama dihentikan dengan
  `docker compose stop` selama uji.
- Commit setelah SHA di atas hanya mengubah dokumentasi (README, `docs/`, `.env.example`,
  CONTRIBUTIONS) dan komentar di `web-b/public/app.js`, tidak mengubah perilaku aplikasi.

## Penggunaan memori

Diukur dengan `docker stats --no-stream` setelah seluruh langkah uji.

| Container | Memori / batas |
|---|---|
| kafka | 356,2 MiB / 1 GiB |
| rabbitmq | 108,8 MiB / 512 MiB |
| app-a | 103,2 MiB / 256 MiB |
| app-b | 86,7 MiB / 256 MiB |
| web-a / web-b | ± 12 MiB / 64 MiB |
| **Total** | **± 680 MiB** |
