# Langkah Demo (12 menit + 5 menit tanya jawab)

Semua memakai broker nyata. Sebelum demo:

```powershell
docker compose up -d --build
curl.exe -s http://localhost:8001/health/ready
curl.exe -s http://localhost:8002/health/ready
docker compose exec app-b python -m app.seed --reset-portions
```

Buka tab: UI A (http://localhost:3000), UI B (http://localhost:3001), RabbitMQ Management
(http://localhost:15672), terminal untuk `docker compose logs -f app-a app-b`.

## 1. Happy path dua UI (± 4 menit)

1. UI A: login `mahasiswa` / `kantin123`. Menu tampil → **REST** A → B (`GET /v1/menu`).
2. Pilih menu dan pesan. A memanggil **gRPC** `CheckMenuAvailability`, lalu membalas 202. Status
   `PENDING`. Catat `transaction_id` dan `correlation_id` di detail pesanan.
3. RabbitMQ Management → Queues → `dapur.prepare-order`: tunjukkan pesan **RabbitMQ** yang lewat.
4. UI B: login `operator` / `dapur123`. Pesanan muncul di antrean sebagai `ACCEPTED`.
5. UI A: status berubah menjadi `ACCEPTED` lewat event **Kafka**. Tunjukkan timeline.
6. UI B: ubah status `PREPARING` → `READY`. UI A ikut berubah (polling 4 detik), versi naik.
7. Telusuri `correlation_id`:
   ```powershell
   docker compose logs app-a app-b | Select-String "<correlation_id>"
   docker compose exec app-b python -m app.kafka_peek --transaction-id <transaction_id>
   ```

## 2. Tiga skenario kegagalan langsung (± 6 menit)

Pilihan utama:

**a. Worker B berhenti**
1. UI B → **Jeda worker**. API B, menu, dan gRPC tetap hidup.
2. UI A: buat pesanan baru → tetap `PENDING` ("Menunggu dapur").
3. RabbitMQ Management: `dapur.prepare-order` berisi 1 pesan *Ready*.
4. UI B → **Lanjutkan worker**. Pesan diproses, status A berubah `ACCEPTED`.

**b. Pesan duplikat**
```powershell
docker compose exec app-b python -m app.publish_test MN-001:2 --copies 3
```
Tunjukkan di log: satu diproses, dua dilewati sebagai duplikat. Porsi menu hanya berkurang sekali
(cek UI B atau `GET /v1/menu`).

**c. B tidak tersedia**
```powershell
docker compose stop app-b
```
UI A: menu menampilkan error "Layanan dapur tidak tersedia" dan pemesanan ditolak, bukan sukses palsu.
Lalu `docker compose start app-b`, tunggu `/health/ready`, menu kembali.

Cadangan (tunjukkan dari log/video jika diminta):

| Skenario | Cara |
|---|---|
| gRPC deadline | `.env` `GRPC_SIMULATED_DELAY_MS=3000` → `docker compose up -d app-b` → pesan di UI A → error 504 deadline. Kembalikan ke `0` |
| Retry habis | `.env` `WORKER_SIMULATE_TRANSIENT_ERROR=1` → `docker compose up -d app-b` → pesan → 3 percobaan → `dapur.prepare-order.failed`, status A `FAILED`. Kembalikan ke `0`, lalu `python -m app.requeue_failed --move-all --reason RETRY_EXHAUSTED` |
| Kontrak invalid | `docker compose exec app-b python -m app.publish_test --invalid` → queue gagal dengan `x-fail-reason=INVALID_COMMAND` |
| Kafka replay | `docker compose exec app-a python -m app.replay` lalu `--show`; bandingkan dengan UI A |
| Restart aplikasi | `docker compose restart app-a app-b` → pesanan, outbox, dan inbox tetap ada |
| Akses tidak berwenang | `curl.exe -s -X POST http://localhost:8002/v1/operator/worker/pause` → 401 |

## 3. Penutup (± 2 menit)

- Tunjukkan `contracts/` (OpenAPI, `kantin.proto`, schema JSON) dan hasil test (`docs/test-report.md`).
- Sebutkan keterbatasan (README).

## Pembagian bicara

| Bagian | Anggota |
|---|---|
| Happy path + A (REST, gRPC client, outbox, consumer Kafka) | Nadya Hidayatul Musyarofah |
| B (gRPC server, worker, outbox Kafka, operator) | Jeffry Malik |
| Skenario kegagalan | Jeffry Malik (worker dijeda, duplikat), Nadya Hidayatul Musyarofah (B tidak tersedia) |
