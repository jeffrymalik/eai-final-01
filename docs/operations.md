# Panduan Pengoperasian

Semua perintah dijalankan dari root repo. Contoh memakai PowerShell; di macOS/Linux sama kecuali
yang ditandai.

| Komponen | URL dari host |
|---|---|
| UI B (operator dapur) | http://localhost:3001 |
| REST B + Swagger | http://localhost:8002/docs |
| RabbitMQ Management | http://localhost:15672 (user/password dari `.env`) |
| gRPC B | `localhost:50051` (dari container A: `app-b:50051`) |
| Kafka | hanya di network Compose: `kafka:9092` |

> Bagian yang ditandai **(A)** diisi oleh pemilik Aplikasi A.

---

## 1. Startup

```powershell
Copy-Item .env.example .env        # sekali saja; macOS/Linux: cp .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

**Sistem siap** bukan saat container `running`, tetapi saat:

```powershell
curl.exe -s http://localhost:8002/health/ready
```

mengembalikan HTTP 200 dan `"ready": true`. Endpoint ini memeriksa database, RabbitMQ, Kafka,
server gRPC, worker, dan dispatcher outbox B. Selama ada yang belum siap, jawabannya 503 dan
menyebut komponennya. `docker compose ps` juga baru menampilkan `app-b (healthy)` setelah itu.
Broker yang lambat start ditangani otomatis (B mencoba menyambung ulang dengan jeda).

Saat start pertama, B membuat skema dan seed data sintetis (22 menu, akun `operator`).

## 2. Shutdown dan jeda worker

| Kebutuhan | Perintah |
|---|---|
| Jeda worker B saja (API B, menu, gRPC tetap hidup; command mengantre di RabbitMQ) | UI B → **Jeda worker**, atau `POST /v1/operator/worker/pause` |
| Lanjutkan worker | UI B → **Lanjutkan worker**, atau `POST /v1/operator/worker/resume` |
| Hentikan semua service, data tetap | `docker compose stop` |
| Nyalakan lagi | `docker compose start` |
| Hentikan dan hapus container, data tetap | `docker compose down` |

Status jeda disimpan di database B, jadi tetap `PAUSED` setelah restart sampai dilanjutkan.

**Jangan** memakai `docker compose down -v` untuk shutdown rutin: perintah itu menghapus volume
(database A dan B, data RabbitMQ, data Kafka). Backup dulu (§5) jika memang ingin reset.

## 3. Membaca dan memulihkan queue gagal

Pesan yang tidak bisa diproses B dipindah ke `dapur.prepare-order.failed` dengan header:

| Header | Arti |
|---|---|
| `x-fail-reason=INVALID_COMMAND` | Pesan tidak sesuai `contracts/messages/prepare-order.v1.schema.json` |
| `x-fail-reason=RETRY_EXHAUSTED` | Gagal karena error sementara 3x (jeda 10 detik) |
| `x-fail-detail` | Penjelasan kesalahan |
| `x-attempts` | Jumlah percobaan |

**Melihat isi** (tidak menghapus apa pun):

```powershell
docker compose exec app-b python -m app.requeue_failed
```

Atau di RabbitMQ Management → Queues → `dapur.prepare-order.failed` → *Get messages*
dengan *Ack mode: Nack message requeue true*.

**Memulihkan** setelah penyebabnya diperbaiki:

```powershell
# satu pesan
docker compose exec app-b python -m app.requeue_failed --move <message_id>
# semua yang gagal karena error sementara
docker compose exec app-b python -m app.requeue_failed --move-all --reason RETRY_EXHAUSTED
```

Script mem-publish pesan ke `kantin.commands` / `order.prepare`, menunggu konfirmasi broker, baru
menghapusnya dari queue gagal. Worker mengenali pesan pulihan (inbox `FAILED`), mereset hitungan
retry, dan memprosesnya. Jika pesanan sebelumnya sudah `FAILED` (v1), hasil barunya menjadi v2
(`FAILED -> ACCEPTED/REJECTED`), sehingga A tetap menerima versi yang lebih baru.

Pesan `INVALID_COMMAND` tidak akan berhasil hanya dengan dipindah; isi pesannya yang salah, jadi
pengirim (A) atau kontrak harus diperbaiki dan command dikirim ulang.

## 4. Replay Kafka

**(A)** Langkah replay consumer group `pemesanan-a-replay-<YYYYMMDD>` ke read model
`order_timeline_replay` diisi pemilik Aplikasi A.

Sisi B: melihat seluruh riwayat topic tanpa consumer group (tidak commit offset, tidak mengubah
apa pun) dan memvalidasi setiap event terhadap schema kontrak:

```powershell
docker compose exec app-b python -m app.kafka_peek
docker compose exec app-b python -m app.kafka_peek --transaction-id <uuid>
```

Riwayat hanya ada selama retention topic (7 hari).

## 5. Backup dan restore SQLite

### Database B

Backup online (aman saat B berjalan, memakai SQLite backup API):

```powershell
docker compose exec app-b python -c "import sqlite3;s=sqlite3.connect('/data/dapur.db');d=sqlite3.connect('/data/backup.db');s.backup(d);d.close()"
New-Item -ItemType Directory -Force backup | Out-Null
docker compose cp app-b:/data/backup.db ./backup/dapur-YYYYMMDD-HHMM.db
```

Restore (B dihentikan dulu):

```powershell
docker compose stop app-b
docker compose run --rm --no-deps -v "${PWD}/backup:/backup:ro" --entrypoint sh app-b -c "rm -f /data/dapur.db-wal /data/dapur.db-shm && cp /backup/dapur-YYYYMMDD-HHMM.db /data/dapur.db"
docker compose start app-b
```

(macOS/Linux: `-v "$(pwd)/backup:/backup:ro"`.) Folder `backup/` tidak masuk Git.

Perhatian: restore mengembalikan status B ke waktu backup. Event yang sudah dikirim ke Kafka
setelah waktu itu tetap ada di topic dan sudah diterapkan A. Lakukan restore hanya saat tidak ada
transaksi berjalan, dan catat di laporan jika dilakukan saat demo.

### Database A

**(A)** diisi pemilik Aplikasi A.

## 6. Rollback versi aplikasi

```powershell
# 1. backup database dulu (§5)
# 2. kembali ke versi sebelumnya
git fetch --tags
git checkout <tag-atau-commit-sebelumnya>
docker compose up -d --build app-b web-b      # tambahkan app-a web-a jika ikut di-rollback
# 3. pastikan siap
curl.exe -s http://localhost:8002/health/ready
```

Skema database B dibuat dengan `CREATE TABLE IF NOT EXISTS`, jadi versi lama tetap bisa membuka
database yang dibuat versi baru selama tidak ada kolom yang dihapus. Jika versi lama gagal start
karena skema, restore backup yang dibuat dengan versi lama tersebut.

Untuk kembali ke versi terbaru: `git checkout main` lalu `docker compose up -d --build`.

## 7. Kontrol demo dan reset data

| Kebutuhan | Cara |
|---|---|
| Demo **deadline gRPC terlampaui** | `.env`: `GRPC_SIMULATED_DELAY_MS=3000`, lalu `docker compose up -d app-b`. Kembalikan ke `0` setelah demo |
| Demo **retry habis** | `.env`: `WORKER_SIMULATE_TRANSIENT_ERROR=1`, lalu `docker compose up -d app-b`. Command akan dicoba 3x lalu masuk queue gagal. Kembalikan ke `0` |
| Demo **B tidak tersedia** | `docker compose stop app-b` (lalu `start`) |
| Kirim command uji tanpa A | `docker compose exec app-b python -m app.publish_test MN-001:2 MN-014:1` |
| Kirim duplikat / command invalid | tambahkan `--copies 3` / `--invalid` |
| Cek gRPC dari sisi B | `docker compose exec app-b python -m app.grpc_client MN-001:2 MN-009:5` |
| Kembalikan porsi menu ke nilai awal | `docker compose exec app-b python -m app.seed --reset-portions` |

Pengaturan simulasi hanya bisa diubah di `.env` server, tidak terbuka untuk pengguna UI.

## 8. Test

```powershell
cd app-b
py -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
cd ..
app-b\.venv\Scripts\python -m pytest tests/app_b -q                   # unit + contract (tanpa broker)
app-b\.venv\Scripts\python -m pytest tests/app_b -q -m integration    # broker nyata, stack harus jalan
```
