# Arsitektur

## Komponen

```mermaid
flowchart LR
    subgraph Browser
        UA[UI A<br/>localhost:3000]
        UB[UI B<br/>localhost:3001]
    end

    subgraph A[Aplikasi A — Pemesanan Kantin]
        WA[web-a<br/>nginx] --> APIA[app-a<br/>FastAPI :8001]
        APIA --- DA[(SQLite A<br/>pemesanan.db)]
        DISPA[Dispatcher outbox A]
        CONSA[Consumer Kafka A]
        DISPA --- DA
        CONSA --- DA
    end

    subgraph B[Aplikasi B — Dapur Kantin]
        WB[web-b<br/>nginx] --> APIB[app-b<br/>FastAPI :8002]
        GRPCB[gRPC server :50051]
        WORKB[Worker PrepareOrder]
        DISPB[Dispatcher outbox B]
        APIB --- DB[(SQLite B<br/>dapur.db)]
        GRPCB --- DB
        WORKB --- DB
        DISPB --- DB
    end

    RMQ{{RabbitMQ<br/>kantin.commands}}
    KAF{{Kafka<br/>order.status.changed}}

    UA --> WA
    UB --> WB
    APIA -- "REST GET /v1/menu<br/>timeout 3 s" --> APIB
    APIA -- "gRPC CheckMenuAvailability<br/>deadline 2 s" --> GRPCB
    DISPA -- "PrepareOrder<br/>publisher confirm" --> RMQ
    RMQ -- "dapur.prepare-order<br/>manual ACK" --> WORKB
    DISPB -- "event, key=transaction_id<br/>acks=all" --> KAF
    KAF -- "group pemesanan-a<br/>commit setelah DB" --> CONSA
```

- Tiap aplikasi punya database sendiri di volume terpisah (`app-a-data`, `app-b-data`).
- A dan B hanya berkomunikasi lewat REST, gRPC, RabbitMQ, dan Kafka. Tidak ada akses tabel lintas
  aplikasi.
- Browser hanya mengakses HTTP. Semua client broker dan gRPC berjalan di network Compose.
- Panggilan A → B membawa service token dari `.env` backend (`X-Service-Token` / metadata gRPC).

## Alur transaksi (happy path)

```mermaid
sequenceDiagram
    autonumber
    actor M as Mahasiswa (UI A)
    participant A as app-a
    participant DA as DB A
    participant R as RabbitMQ
    participant B as app-b (API/gRPC/worker)
    participant DB as DB B
    participant K as Kafka
    actor O as Operator (UI B)

    M->>A: GET /v1/menu
    A->>B: REST GET /v1/menu (timeout 3 s)
    B-->>A: daftar menu
    A-->>M: menu

    M->>A: POST /v1/orders
    A->>B: gRPC CheckMenuAvailability (deadline 2 s)
    B-->>A: tersedia
    A->>DA: BEGIN: order PENDING + outbox_command; COMMIT
    A-->>M: 202 + transaction_id

    A->>R: publish PrepareOrder (confirm)
    A->>DA: outbox_command = SENT
    R->>B: deliver PrepareOrder
    B->>DB: BEGIN: cek inbox, kurangi porsi, kitchen_order,<br/>inbox PROCESSED, outbox_event ACCEPTED v1; COMMIT
    B->>R: ACK

    B->>K: publish order.status.changed v1 (acks=all)
    B->>DB: outbox_event = SENT
    K->>A: event v1
    A->>DA: BEGIN: dedup event_id, version guard,<br/>status + timeline; COMMIT
    A->>K: commit offset
    M->>A: polling status (4 s)

    O->>B: POST /v1/operator/orders/{id}/status PREPARING
    B->>DB: status + outbox_event v2
    B->>K: event v2 (lalu READY v3, PICKED_UP v4)
    K->>A: event v2..v4
```

`correlation_id` dibuat A saat `POST /v1/orders` dan dibawa di request gRPC, command, event, dan
setiap baris log, sehingga satu transaksi bisa ditelusuri di log kedua aplikasi:

```powershell
docker compose logs app-a app-b | Select-String "<correlation_id>"
```

## Status pesanan

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /v1/orders (A)
    PENDING --> ACCEPTED: worker B, v1
    PENDING --> REJECTED: porsi habis / menu nonaktif, v1
    PENDING --> FAILED: invalid / retry habis
    FAILED --> ACCEPTED: pemulihan manual
    FAILED --> REJECTED: pemulihan manual
    ACCEPTED --> PREPARING: operator B
    PREPARING --> READY: operator B
    READY --> PICKED_UP: operator B
    REJECTED --> [*]
    PICKED_UP --> [*]
```

## Reliability

| Mekanisme | Di mana |
|---|---|
| Outbox command | A: `outbox_command`, ditulis satu transaksi dengan pesanan |
| Outbox event | B: `outbox_event`, ditulis satu transaksi dengan hasil bisnis |
| Inbox / dedup command | B: `inbox.message_id` UNIQUE |
| Dedup event | A: `processed_events.event_id` UNIQUE |
| Version guard | A: event dengan `aggregate_version` ≤ versi tersimpan tidak menimpa status |
| Retry terbatas | B: maks 3 percobaan, jeda 10 s via `dapur.prepare-order.retry` (TTL), hitungan disimpan di DB |
| Queue gagal | `dapur.prepare-order.failed` dengan header `x-fail-reason`, dipulihkan via `app.requeue_failed` |
| Timeout / deadline | REST 3 s, gRPC 2 s; UI menampilkan error, bukan sukses palsu |
| Kafka consumer | auto-commit OFF, commit offset setelah transaksi DB A |
| Replay | group baru `pemesanan-a-replay-<YYYYMMDD>` ke database demo terpisah |

Detail kontrak: [`contracts/contract-api.md`](../contracts/contract-api.md).
