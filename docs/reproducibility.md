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
| Tanggal | 2026-12-17 |
| OS | Windows 11 Home Single Language (build 26300) |
| Docker / Compose | 29.9.3 / v5.7.0 |
| Commit SHA | `5c92ebe130d51cc0be6f8b7efb2b1b1a2e08bbbb` |

| Langkah | Hasil |
|---|---|
| 1–2 Clone dan `.env` | ✅ `compose config --quiet` exit 0 |
| 3–4 Startup | ✅ build + up 48 s, `/health/ready` A dan B 200 setelah 9 s, seed terbentuk otomatis |
| 5 Transaksi penuh | ✅ `PENDING → ACCEPTED v1 → PREPARING v2 → READY v3 → PICKED_UP v4`, `correlation_id` sama di A dan B |
| 6 Test | ✅ A 39 passed, B 37 passed; integrasi A 2 passed, B 4 passed |
| 7 Pause/resume worker | ✅ pesanan menunggu di queue, setelah resume `ACCEPTED` |
| 8 Duplikat | ✅ porsi MN-001 20 → 18 (berkurang sekali) |
| 9 Restart | ✅ jumlah `orders`, `outbox_command`, `inbox`, `outbox_event` sama sebelum dan sesudah |
| 10 Replay | ✅ 13 event dibaca, 0 duplikat, DB utama tidak disentuh |

Catatan:
- Image dasar sudah ada di cache saat uji, jadi waktu build tidak termasuk download. Di perangkat
  baru, build pertama butuh internet dan lebih lama.
- Port 3000, 3001, 8001, 8002, 15672, dan 50051 harus kosong.

## Penggunaan memori

| Container | Memori / batas |
|---|---|
| kafka | 401,6 MiB / 1 GiB |
| rabbitmq | 118,6 MiB / 512 MiB |
| app-a | 86,5 MiB / 256 MiB |
| app-b | 69,6 MiB / 256 MiB |
| web-a / web-b | ± 12 MiB / 64 MiB |
| **Total** | **± 700 MiB** |
