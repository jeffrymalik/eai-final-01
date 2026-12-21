# Panduan Pengoperasian

Semua perintah dijalankan dari root repo. Contoh memakai PowerShell; di macOS/Linux sama kecuali
yang ditandai.

| Komponen | URL dari host |
|---|---|
| UI A (mahasiswa) | http://localhost:3000 |
| REST A + Swagger | http://localhost:8001/docs |
| UI B (operator dapur) | http://localhost:3001 |
| REST B + Swagger | http://localhost:8002/docs |
| RabbitMQ Management | http://localhost:15672 (user/password dari `.env`) |
| gRPC B | `localhost:50051` (dari container A: `app-b:50051`) |
| Kafka | hanya di network Compose: `kafka:9092` |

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

Untuk A, cek juga:

```powershell
curl.exe -s http://localhost:8001/health/ready
```

A siap jika database, RabbitMQ, Kafka, dispatcher outbox, dan consumer Kafka A siap. Status B
(`dependencies_info.app_b_rest` / `app_b_grpc`) hanya informasi: A sengaja tetap hidup saat B mati
supaya UI A bisa menampilkan error yang jujur. Saat start pertama, A membuat akun demo
`mahasiswa` (password dari `.env`) dan `mahasiswa2`..`mahasiswa10` (password sama).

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

Sisi A: replay memakai consumer group **baru** `pemesanan-a-replay-<YYYYMMDD>` yang membaca dari
offset paling awal, lalu membangun read model `order_timeline_replay` dan `order_status_replay` di
database demo terpisah (`/data/pemesanan-replay.db`). Group utama `pemesanan-a` dan database utama
A tidak disentuh, dan tidak ada command `PrepareOrder` yang dikirim ulang.

```powershell
docker compose exec app-a python -m app.replay                   # group hari ini, baca seluruh riwayat
docker compose exec app-a python -m app.replay --show            # status per pesanan hasil replay
docker compose exec app-a python -m app.replay --show <transaction_id>
docker compose exec app-a python -m app.replay --group-suffix 2  # group baru lagi -> baca dari awal lagi
```

Menjalankan ulang dengan group yang sama hanya membaca event baru (offset group sudah di-commit).
Event yang terbaca dua kali tidak membuat baris ganda (`event_id` PRIMARY KEY), dan versi lama
tidak menimpa status versi baru. Bandingkan hasil `--show` dengan UI A: statusnya harus sama.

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

Sama seperti B, dengan container `app-a` dan file `/data/pemesanan.db`:

```powershell
docker compose exec app-a python -c "import sqlite3;s=sqlite3.connect('/data/pemesanan.db');d=sqlite3.connect('/data/backup.db');s.backup(d);d.close()"
New-Item -ItemType Directory -Force backup | Out-Null
docker compose cp app-a:/data/backup.db ./backup/pemesanan-YYYYMMDD-HHMM.db
```

Restore:

```powershell
docker compose stop app-a
docker compose run --rm --no-deps -v "${PWD}/backup:/backup:ro" --entrypoint sh app-a -c "rm -f /data/pemesanan.db-wal /data/pemesanan.db-shm && cp /backup/pemesanan-YYYYMMDD-HHMM.db /data/pemesanan.db"
docker compose start app-a
```

Perhatian: offset consumer group `pemesanan-a` disimpan di Kafka, bukan di database A. Setelah
restore, event yang datang sesudah waktu backup tidak dibaca ulang otomatis. Jika perlu, setelah
restore jalankan replay (§4) untuk membandingkan, atau reset offset group utama ke awal saat A
berhenti (`kafka-consumer-groups.sh --group pemesanan-a --reset-offsets --to-earliest --execute`);
dedup `event_id` dan version guard membuat pembacaan ulang aman. Outbox A yang masih `PENDING` di
backup akan dikirim ulang dengan `message_id` yang sama, dan B mendeduplikasinya.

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

### Reset data demo

Ada tiga tingkat reset. Pilih yang paling ringan yang cukup.

| Tingkat | Yang berubah | Yang tetap |
|---|---|---|
| 1. Reset porsi | Porsi 22 menu kembali ke nilai seed | Pesanan, riwayat, akun, queue, topic |
| 2. Uji bersih di project terpisah | Stack baru dengan data kosong | Seluruh data stack utama (`kantin`) |
| 3. Reset total | Semua data A, B, RabbitMQ, dan Kafka dihapus lalu seed dibuat ulang | Kode dan `.env` |

**1. Reset porsi**: `docker compose exec app-b python -m app.seed --reset-portions`.

**2. Uji bersih tanpa menghapus data utama**: jalankan stack dengan nama project lain, sehingga
volume-nya terpisah (langkah lengkap di `docs/reproducibility.md`):

```powershell
docker compose stop                              # port sama, stack utama dihentikan dulu
docker compose -p kantin-fresh up -d --build
# ... uji ...
docker compose -p kantin-fresh down -v           # hanya menghapus volume kantin-fresh
docker compose start                             # stack utama kembali dengan data lamanya
```

**3. Reset total** (misalnya sebelum demo). Data yang dihapus tidak bisa dikembalikan, jadi
backup dulu bila perlu (§5):

```powershell
docker compose down -v           # hapus container + volume: DB A, DB B, RabbitMQ, Kafka
docker compose up -d --build     # buat ulang; seed menu dan akun demo berjalan otomatis
docker compose ps                # tunggu app-a dan app-b (healthy)
curl.exe -s http://localhost:8001/health/ready
curl.exe -s http://localhost:8002/health/ready
```

Reset A dan B selalu bersamaan. Menghapus database salah satu aplikasi saja membuat keduanya
tidak sinkron: pesanan di A tanpa pasangan di B, atau event Kafka lama yang dibaca ulang
dengan offset yang tidak cocok.

Akun demo hanya dibuat jika belum ada (`INSERT OR IGNORE`). Perubahan username/password di
`.env` baru berlaku setelah reset total.

## 8. Test

```powershell
cd app-b
py -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
cd ..
app-b\.venv\Scripts\python -m pytest tests/app_b -q                   # unit + contract (tanpa broker)
app-b\.venv\Scripts\python -m pytest tests/app_b -q -m integration    # broker nyata, stack harus jalan
```

Test A dijalankan **terpisah** dari test B (keduanya memakai nama paket `app`):

```powershell
cd app-a
py -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
cd ..
app-a\.venv\Scripts\python -m pytest tests/app_a -q                   # unit + contract (tanpa broker)
app-a\.venv\Scripts\python -m pytest tests/app_a -q -m integration    # A <-> B lewat broker nyata
```
