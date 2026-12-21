# Kontribusi Anggota — Kelompok 1

Repo: https://github.com/jeffrymalik/eai-final-01

Setiap anggota dapat menjelaskan minimal satu API, satu pesan, dan satu bukti pengujian dari
bagiannya.

## Ringkasan

| Anggota | NIM | Tanggung jawab utama |
|---|---|---|
| Jeffry Malik | 2413000001 | Aplikasi B (Dapur Kantin): app-b, web-b, kontrak awal, compose, panduan operasi |
| Nadya Hidayatul Musyarofah | 2413000019 | Aplikasi A (Pemesanan Kantin): app-a, web-a |

## Jeffry Malik — Aplikasi B (Dapur Kantin)

**Tugas dan file/fitur**

| Fitur | File |
|---|---|
| Kontrak REST, gRPC, command/event | `contracts/` |
| Compose stack, healthcheck, kafka-init | `compose.yaml`, `app-b/Dockerfile` |
| Skema DB B, seed 22 menu, login operator | `app-b/app/db.py`, `seed.py`, `auth.py` |
| REST `GET /v1/menu` + service token + correlation id | `app-b/app/menu.py`, `deps.py`, `correlation.py` |
| gRPC `CheckMenuAvailability` | `app-b/app/grpc_server.py`, `grpc_client.py` |
| Worker `PrepareOrder`: inbox dedup, retry, queue gagal, pause/resume | `app-b/app/worker.py`, `prepare_order.py` |
| Outbox → Kafka, tool `kafka_peek` | `app-b/app/dispatcher.py`, `events.py`, `kafka_peek.py` |
| API operator: antrean, transisi status, ringkasan | `app-b/app/operator_api.py` |
| UI operator dapur | `web-b/` |
| Pemulihan queue gagal | `app-b/app/requeue_failed.py` |
| Panduan pengoperasian | `docs/operations.md` |

**Commit/PR**

- PR #1 `feature/app-b`: https://github.com/jeffrymalik/eai-final-01/pull/1
- Commit utama: `b6f1dd8` (kontrak), `3fa676a` (compose + skeleton), `084358d` (DB + seed),
  `9bd0a9e` (REST menu), `7d9a4b8` (gRPC), `ac52c78` (worker), `008b6e2` (outbox Kafka),
  `97bd6f6` (API operator), `f111429` (UI B), `3d50d80` (test + recovery + operasi)
- PR #3 `docs/final-docs`: https://github.com/jeffrymalik/eai-final-01/pull/3
  (`b0e13ed`: README, CONTRIBUTIONS, dan isi `docs/`)
- PR #4 `ui/redesign`: https://github.com/jeffrymalik/eai-final-01/pull/4
  (`a05630e`: redesign tampilan web-a dan web-b)

**Test yang dikerjakan**: `tests/app_b/` — `test_prepare_order.py`, `test_api.py`,
`test_grpc_and_dispatcher.py`, `test_integration_broker.py`.

**Yang bisa dijelaskan saat demo**

- **API**: `POST /v1/operator/orders/{id}/status`. Operator mengubah status; transisi yang tidak
  valid ditolak dengan 409, dan setiap perubahan menulis event baru dengan `aggregate_version` +1.
- **Pesan**: command `PrepareOrder` di RabbitMQ. Worker mengecek inbox `message_id`, mengurangi
  porsi, dan menulis outbox event dalam satu transaksi, lalu ACK setelah commit.
- **Test**: `test_pesan_duplikat_tidak_menggandakan_efek_bisnis`. Pesan yang sama dikirim dua
  kali, porsi hanya berkurang sekali.

## Nadya Hidayatul Musyarofah — Aplikasi A (Pemesanan Kantin)

**Tugas dan file/fitur**

| Fitur | File |
|---|---|
| Skema DB A, akun mahasiswa, login | `app-a/app/db.py`, `seed.py`, `auth.py` |
| Klien REST + gRPC ke B (timeout, deadline, error) | `app-a/app/kitchen_client.py` |
| Buat pesanan: pending + outbox satu transaksi, idempotency key | `app-a/app/orders.py` |
| Dispatcher outbox → RabbitMQ (publisher confirm) | `app-a/app/dispatcher.py` |
| Consumer Kafka, read model, version guard | `app-a/app/consumer.py`, `projection.py` |
| Replay Kafka ke read model terpisah | `app-a/app/replay.py` |
| UI mahasiswa | `web-a/` |

**Commit/PR**

- PR #2 `feature/app-a`: https://github.com/jeffrymalik/eai-final-01/pull/2
- Commit: `d0beb58`

**Test yang dikerjakan**: `tests/app_a/` — `test_a_api.py`, `test_a_kitchen_client.py`,
`test_a_projection.py`, `test_a_dispatcher.py`, `test_a_integration.py`.

**Yang bisa dijelaskan saat demo**

- **API**: `POST /v1/orders`. A melakukan pre-check gRPC (deadline 2 s), lalu menyimpan pesanan
  `PENDING` dan outbox command dalam satu transaksi, dan membalas 202 + `transaction_id`.
- **Pesan**: event Kafka `order.status.changed`. Consumer A melakukan dedup `event_id`, event versi
  lama tidak menimpa status, lalu offset di-commit setelah transaksi DB.
- **Test**: `test_versi_lama_tidak_menimpa_versi_baru`.

## Bantuan eksternal / AI

Dalam pengerjaan proyek ini, kelompok memakai AI sebagai asisten pemrograman. AI menulis
sebagian besar kode Aplikasi A (app-a dan web-a) beserta test-nya, membantu menulis sebagian
kode Aplikasi B (app-b dan web-b), serta membantu menyusun dokumentasi seperti README, panduan
pengoperasian, langkah demo, laporan pengujian, catatan reproducibility, dan CONTRIBUTIONS.md.
Anggota kelompok menentukan desain alur dan kontrak integrasi, lalu meninjau, menjalankan, dan
menguji seluruh kode hasil bantuan AI di laptop masing-masing. Setiap anggota memahami dan dapat
menjelaskan bagian yang menjadi tanggung jawabnya.
