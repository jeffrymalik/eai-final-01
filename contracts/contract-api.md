# Kontrak Integrasi — Kelompok 1 (Pemesanan Kantin ↔ Dapur Kantin)

Semua komunikasi A ↔ B mengikuti file di folder ini. Perubahan kontrak = PR yang direview kedua anggota.

| File | Isi |
|---|---|
| `openapi-b-dapur.yaml` | REST B: `GET /v1/menu` (untuk A), endpoint operator, pause/resume worker, health |
| `openapi-a-pemesanan.yaml` | REST A untuk UI A: menu, buat pesanan, daftar & detail pesanan |
| `kantin.proto` | gRPC unary `CheckMenuAvailability` |
| `messages/prepare-order.v1.schema.json` | Command RabbitMQ A → B |
| `messages/order-status-changed.v1.schema.json` | Event Kafka B → A |

## 1. Ringkasan jalur

| Jalur | Dari → Ke | Nama | Timeout / jaminan |
|---|---|---|---|
| REST | A → B | `GET http://app-b:8002/v1/menu` | timeout 3 s, cek status HTTP |
| gRPC | A → B | `kantin.v1.KitchenService/CheckMenuAvailability` @ `app-b:50051` | deadline 2 s |
| RabbitMQ | A → B | command `PrepareOrder` | publisher confirm, manual ACK setelah commit |
| Kafka | B → A | topic `order.status.changed` | acks=all, consumer auto-commit OFF |

Semua panggilan service-to-service membawa service token (`X-Service-Token` / metadata gRPC `x-service-token`) dari `.env` backend. Token tidak pernah masuk bundle frontend.

## 2. RabbitMQ

| Objek | Nama | Catatan |
|---|---|---|
| Exchange | `kantin.commands` | direct, durable |
| Routing key | `order.prepare` | |
| Queue utama | `dapur.prepare-order` | durable; dikonsumsi worker B |
| Queue retry | `dapur.prepare-order.retry` | `x-message-ttl = 10000` (10 s), dead-letter kembali ke `kantin.commands` / `order.prepare` |
| Queue gagal | `dapur.prepare-order.failed` | durable; tidak dikonsumsi otomatis |

Properti pesan AMQP: `message_id` = `message_id` di body, `content_type = application/json`, `delivery_mode = 2` (persistent), header `x-correlation-id`.

### Aturan worker B
1. Validasi JSON terhadap schema. **Invalid** → kirim ke `.failed` dengan header `x-fail-reason=INVALID_COMMAND`, tunggu confirm, baru ACK pesan asal.
2. Cek tabel `inbox` B berdasarkan `message_id`:
   - sudah `PROCESSED` → ACK saja (duplikat, tidak ada efek bisnis kedua).
3. Dalam **satu transaksi DB B**: cek & kurangi porsi, simpan `kitchen_order`, tulis `inbox(message_id, PROCESSED)`, tulis `outbox_event` (ACCEPTED atau REJECTED, `aggregate_version = 1`). Commit → ACK.
4. **Error sementara** (mis. DB terkunci): tambah `inbox.attempts` (disimpan di DB, jadi restart tidak mereset hitungan).
   - `attempts < 3` → publish ke `.retry` (confirm) lalu ACK asal.
   - `attempts >= 3` → publish ke `.failed` dengan `x-fail-reason=RETRY_EXHAUSTED`, lalu tulis event `FAILED` ke outbox B, lalu ACK asal.
5. Porsi habis **bukan** error sementara → event `REJECTED` dengan `reason=INSUFFICIENT_PORTIONS`, tanpa retry.

### Pemulihan manual queue gagal
Operator membaca pesan di RabbitMQ Management (`http://localhost:15672`), memperbaiki penyebab, lalu memindahkan pesan kembali ke `dapur.prepare-order` (script `docker compose exec app-b python -m app.requeue_failed --move <message_id>`: publish ulang dengan confirm, baru ACK di queue gagal). Prosedurnya ditulis di `docs/operations.md`.

## 3. Kafka

| Item | Nilai |
|---|---|
| Topic | `order.status.changed` (3 partition, replication 1 — lab single-node KRaft) |
| Key | `transaction_id` |
| Retention | 7 hari (cukup untuk demo replay) |
| Producer B | `acks=all`, `enable_idempotence=true` |
| Consumer group utama A | `pemesanan-a` |
| Consumer group replay | `pemesanan-a-replay-<YYYYMMDD>` dengan `auto_offset_reset=earliest`, menulis ke **read model terpisah** (`order_timeline_replay`), tidak membuat command baru |

### Aturan consumer A
1. Auto-commit OFF.
2. Dalam **satu transaksi DB A**:
   - `event_id` sudah ada di `processed_events` → lewati (duplikat).
   - `aggregate_version <= orders.aggregate_version` → simpan ke timeline sebagai "diabaikan (versi lama)", **jangan** timpa status.
   - `aggregate_version > orders.aggregate_version + 1` → versi terlewat: tetap terapkan (status terbaru menang), catat `version_gap=true` di log/timeline.
   - selain itu → update status, `aggregate_version`, `queue_number`, tambah baris timeline, simpan `event_id` ke `processed_events`.
3. Commit DB → commit offset Kafka.

Tidak diklaim exactly-once lintas DB dan broker. Yang dijamin: at-least-once + deduplikasi.

## 4. Status pesanan

```
          (A)                     (event dari B)
  POST → PENDING ──► ACCEPTED (v1) ──► PREPARING (v2) ──► READY (v3) ──► PICKED_UP (v4)
              │
              ├──► REJECTED (v1)   porsi habis / menu nonaktif
              └──► FAILED          invalid / retry habis
```

- `PENDING` hanya ada di A (`aggregate_version = 0`).
- `ACCEPTED/REJECTED/FAILED` dibuat worker B. `PREPARING/READY/PICKED_UP` dibuat operator B lewat UI (masing-masing `event_id` baru, versi +1).
- Transisi yang tidak sesuai panah di atas → B menolak dengan HTTP 409.
- UI A menampilkan `PENDING` apa adanya ("Menunggu dapur"). Tidak boleh ada sukses palsu.

## 5. Outbox

| Tabel | Pemilik | Kolom penting |
|---|---|---|
| `outbox_command` | A | `message_id`, `payload`, `status (PENDING/SENT)`, `attempts`, `last_error`, `created_at`, `sent_at` |
| `outbox_event` | B | `event_id`, `transaction_id`, `aggregate_version`, `payload`, `status`, `attempts`, `sent_at` |
| `inbox` | B | `message_id` (UNIQUE), `status`, `attempts`, `first_seen_at` |
| `processed_events` | A | `event_id` (UNIQUE), `processed_at` |

Dispatcher membaca baris `PENDING` setiap ±1 detik, publish, **tunggu confirm broker**, baru set `SENT`. Jika crash di antara publish dan update, pesan bisa terkirim dua kali. Ini aman karena penerima melakukan dedup.

## 6. Correlation ID
Dibuat A saat `POST /v1/orders`, dibawa di gRPC request, command, event, dan setiap baris log (`correlation_id=...`). Demo happy path: cari satu `correlation_id` di log A dan B.

## 7. Versi schema
`schema_version` naik jika ada field wajib baru atau makna field berubah. Penerima menolak versi yang tidak dikenal (command → queue gagal, event → log + lewati tanpa memperbarui status).
