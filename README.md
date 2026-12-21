# eai-final-g01 — Pemesanan Kantin ↔ Dapur Kantin

Final Project EAI, Kelompok 1. Dua aplikasi web terpisah yang menyelesaikan satu proses bisnis:
mahasiswa memilih menu dan memesan (**Aplikasi A — Pemesanan Kantin**), dapur menerima antrean dan
mengubah status sampai siap diambil (**Aplikasi B — Dapur Kantin**), lalu pemesan melihat statusnya.

| Integrasi | Arah | Nama |
|---|---|---|
| REST | A → B | `GET /v1/menu` |
| gRPC unary | A → B | `CheckMenuAvailability` |
| RabbitMQ (command) | A → B | `PrepareOrder` |
| Kafka (event) | B → A | `order.status.changed` |

Masing-masing aplikasi punya UI, backend (FastAPI), dan database SQLite sendiri di volume terpisah.
Tidak ada pembacaan database lintas aplikasi.

## Video demo

Video demo (3–5 menit): https://drive.google.com/file/d/1Xl4xfeNktiX3MPIwZog3uKhEtdyvWYfR/view?usp=sharing

## Isi repo

| Lokasi | Isi |
|---|---|
| `app-a/` | Backend A: API, dispatcher outbox → RabbitMQ, consumer Kafka, tool replay |
| `app-b/` | Backend B: API, server gRPC, worker RabbitMQ, dispatcher outbox → Kafka, tool operasi |
| `web-a/`, `web-b/` | UI A dan UI B (HTML + JS statis, disajikan nginx, `/api/*` diteruskan ke backend) |
| `contracts/` | OpenAPI A dan B, `kantin.proto`, JSON Schema command/event, `contract-api.md` |
| `tests/` | Unit, contract, dan integration test (`tests/app_a`, `tests/app_b`) |
| `docs/` | Arsitektur, langkah demo, hasil pengujian, reproducibility, panduan pengoperasian |
| `compose.yaml` | RabbitMQ, Kafka (KRaft single-node), app-a, app-b, web-a, web-b |
| `.env.example` | Konfigurasi lokal contoh (kredensial demo, bukan secret nyata) |
| `CONTRIBUTIONS.md` | Pembagian tugas dan tautan commit/PR tiap anggota |

## Prasyarat

- Git
- Docker Desktop (Windows: Linux containers + WSL2) atau Docker Engine + Compose v2
- Disarankan memori Docker ≥ 4 GB. Batas memori per container ada di `compose.yaml`
  (RabbitMQ 512 MB, Kafka 1 GB, app-a/app-b 256 MB, web 64 MB).
- Internet saat build pertama (download image dan dependency Python)
- Hanya untuk menjalankan test dari host: Python 3.12+ (image memakai 3.12, test lokal diuji dengan 3.14)

Versi image dipin: `rabbitmq:4.1.4-management`, `apache/kafka:3.9.1`. Dependency Python dikunci di
`app-*/requirements.txt`.

## Startup

```powershell
git clone https://github.com/jeffrymalik/eai-final-01.git
cd eai-final-01

Copy-Item .env.example .env          # macOS/Linux: cp .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose logs --tail 100
```

Saat start pertama, seed data sintetis dibuat otomatis: B membuat 22 menu dan akun operator, A
membuat akun mahasiswa. Tidak ada file tambahan yang perlu disalin.

### Kapan sistem siap

Status container `running` **belum** berarti siap. Sistem siap jika kedua perintah ini mengembalikan
HTTP 200 dengan `"ready": true`:

```powershell
curl.exe -s http://localhost:8002/health/ready   # B: DB, RabbitMQ, Kafka, server gRPC, worker, dispatcher
curl.exe -s http://localhost:8001/health/ready   # A: DB, RabbitMQ, Kafka, dispatcher, consumer Kafka
```

Selama ada komponen yang belum siap, jawabannya 503 dan menyebut komponennya. `docker compose ps`
juga baru menampilkan `app-a (healthy)` dan `app-b (healthy)` setelah itu. Broker yang lambat start
ditangani dengan healthcheck Compose dan retry koneksi di aplikasi. Biasanya siap dalam 1–2 menit.

## URL lokal

Semua port hanya dipublikasikan ke `127.0.0.1`.

| Komponen | URL |
|---|---|
| UI A (mahasiswa) | http://localhost:3000 |
| UI B (operator dapur) | http://localhost:3001 |
| REST A + Swagger | http://localhost:8001/docs |
| REST B + Swagger | http://localhost:8002/docs |
| RabbitMQ Management | http://localhost:15672 |
| gRPC B | `localhost:50051` (dari container A: `app-b:50051`) |
| Kafka | hanya di network Compose: `kafka:9092` |

## Akun demo

Kredensial ini khusus demo lokal (nilainya dari `.env`), tidak dipakai untuk layanan nyata.

| Aplikasi | Peran | Username | Password |
|---|---|---|---|
| UI A | Mahasiswa | `mahasiswa` (juga `mahasiswa2`..`mahasiswa10`) | `kantin123` |
| UI B | Operator dapur | `operator` | `dapur123` |
| RabbitMQ Management | Admin broker | `kantin` | `kantin-demo-pass` |

Panggilan A → B (REST dan gRPC) memakai service token (`SERVICE_TOKEN` di `.env`) yang hanya
disimpan di backend, tidak pernah dikirim ke browser.

## Alur utama

1. Mahasiswa login di UI A, melihat menu. A mengambil menu dari B lewat REST (timeout 3 s).
2. Mahasiswa memesan. A memanggil gRPC `CheckMenuAvailability` ke B (deadline 2 s) sebagai pre-check.
3. A menyimpan pesanan `PENDING` dan `outbox_command` dalam satu transaksi, lalu membalas `202` +
   `transaction_id`.
4. Dispatcher A mengirim command `PrepareOrder` ke RabbitMQ dengan publisher confirm.
5. Worker B memeriksa `message_id` (inbox), mengurangi porsi, menyimpan pesanan, inbox, dan
   `outbox_event` dalam satu transaksi, lalu ACK.
6. Dispatcher B mengirim event `order.status.changed` ke Kafka (key `transaction_id`).
7. Consumer A memperbarui status dan timeline, lalu commit offset. UI A polling setiap 4 detik.
8. Operator B mengubah status `ACCEPTED → PREPARING → READY → PICKED_UP`. Setiap perubahan menjadi
   event baru dengan `aggregate_version` naik.

Diagram lengkap ada di [`docs/architecture.md`](docs/architecture.md), kontrak di
[`contracts/contract-api.md`](contracts/contract-api.md).

## Test

Test A dan test B dijalankan **terpisah** karena keduanya memakai nama paket `app`.

```powershell
# B
py -m venv app-b\.venv
app-b\.venv\Scripts\pip install -r app-b\requirements-dev.txt
app-b\.venv\Scripts\python -m pytest tests/app_b -q                  # unit + contract, tanpa broker
app-b\.venv\Scripts\python -m pytest tests/app_b -q -m integration   # broker nyata, stack harus jalan

# A
py -m venv app-a\.venv
app-a\.venv\Scripts\pip install -r app-a\requirements-dev.txt
app-a\.venv\Scripts\python -m pytest tests/app_a -q
app-a\.venv\Scripts\python -m pytest tests/app_a -q -m integration
```

macOS/Linux: ganti `py` dengan `python3` dan `\.venv\Scripts\` dengan `/.venv/bin/`.
Hasil terakhir ada di [`docs/test-report.md`](docs/test-report.md).

## Operasi dan demo

- [`docs/operations.md`](docs/operations.md): startup, jeda/lanjut worker, membaca dan memulihkan
  queue gagal, replay Kafka, backup/restore SQLite, rollback versi, kontrol simulasi.
- [`docs/demo.md`](docs/demo.md): urutan demo 12 menit dan skenario kegagalan.
- [`docs/reproducibility.md`](docs/reproducibility.md): catatan uji fresh clone.

Menghentikan tanpa menghapus data: `docker compose stop` (nyalakan lagi: `docker compose start`).
**Jangan** memakai `docker compose down -v` untuk shutdown rutin karena menghapus semua volume.
Cara reset data demo (porsi saja, uji bersih, atau reset total) ada di
[`docs/operations.md`](docs/operations.md) §7 bagian *Reset data demo*.

## Troubleshooting

| Gejala | Penyebab dan solusi |
|---|---|
| `failed to connect to the docker API` | Docker Desktop belum jalan. Buka Docker Desktop, tunggu sampai *Engine running* |
| `isi RABBITMQ_USER di .env` saat `compose config` | `.env` belum dibuat. Jalankan `Copy-Item .env.example .env` |
| Port 3000/3001/8001/8002/15672 sudah dipakai | Hentikan aplikasi lain yang memakai port itu, atau ubah sisi host di `compose.yaml` |
| `/health/ready` 503 lama setelah start | Lihat komponen yang disebut, lalu `docker compose logs kafka rabbitmq app-b --tail 100`. Kafka paling lambat start |
| `kafka-init` exit dengan error | Kafka belum sehat. Jalankan ulang: `docker compose up -d` |
| UI A menampilkan "Menu tidak tersedia" / "Layanan dapur tidak tersedia" | B mati atau belum siap. Ini perilaku yang benar (tidak ada sukses palsu). Cek `docker compose ps app-b` |
| Pesanan tetap `PENDING` | Worker B dijeda (UI B → *Lanjutkan worker*) atau pesan masuk queue gagal (lihat `docs/operations.md` §3) |
| Kafka/RabbitMQ crash karena memori | Naikkan memori Docker Desktop (Settings → Resources) |
| Data lama membuat hasil uji membingungkan | Uji bersih dengan nama project baru: `docker compose -p kantin-fresh up -d --build` |

## Keterbatasan

- SQLite dipakai untuk kesederhanaan lab; satu penulis dalam satu waktu, tidak untuk beban tinggi.
- Kafka single-node (KRaft) dengan replication factor 1; tidak tahan kegagalan broker.
- gRPC memakai channel tanpa TLS dan semua HTTP tanpa HTTPS; aman hanya karena berjalan di
  network Compose dan loopback lokal.
- Autentikasi sederhana: token sesi acak (berlaku 8 jam) dan service token statis dari `.env`,
  tanpa rotasi token.
- Pre-check gRPC hanya informasi saat pengecekan, bukan reservasi. B tetap memvalidasi porsi saat
  memproses command, sehingga pesanan bisa `REJECTED` walaupun pre-check lolos.
- Pengiriman pesan at-least-once + deduplikasi; tidak ada exactly-once lintas database dan broker.
- Restore backup salah satu database tidak otomatis menyelaraskan aplikasi lain (lihat
  `docs/operations.md` §5).
- Replay Kafka hanya bisa membaca riwayat selama retention topic (7 hari).
- Belum ada CI; test dijalankan lokal dan hasilnya dicatat di `docs/test-report.md`.

## Kontribusi

Lihat [`CONTRIBUTIONS.md`](CONTRIBUTIONS.md).
