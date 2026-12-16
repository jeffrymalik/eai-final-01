# Laporan Hasil Pengujian

Dijalankan 2026-12-17 di Windows 11 Home Single Language (build 26300), Docker 29.9.3,
Docker Compose v5.7.0, Python 3.14.8 (test dari host), commit `5c92ebe`.

## Ringkasan

| Jenis | Lokasi | Hasil |
|---|---|---|
| Unit + contract A | `tests/app_a` | **39 passed**, 2 skipped (integration) |
| Unit + contract B | `tests/app_b` | **37 passed**, 4 skipped (integration) |
| Integrasi broker nyata A | `tests/app_a/test_a_integration.py` | **2 passed** |
| Integrasi broker nyata B | `tests/app_b/test_integration_broker.py` | **4 passed** |

```text
app-a\.venv\Scripts\python -m pytest tests/app_a -q                  -> 39 passed, 2 skipped in 21.70s
app-b\.venv\Scripts\python -m pytest tests/app_b -q                  -> 37 passed, 4 skipped in 10.31s
app-b\.venv\Scripts\python -m pytest tests/app_b -q -m integration   -> 4 passed, 37 deselected in 12.13s
app-a\.venv\Scripts\python -m pytest tests/app_a -q -m integration   -> 2 passed, 39 deselected in 3.30s
```

Hasil yang sama didapat lagi saat uji fresh clone (lihat `docs/reproducibility.md`).

Unit test yang hijau tidak membuktikan alur RabbitMQ/Kafka berjalan; bukti broker nyata ada di
test integrasi dan skenario manual di bawah.

## Pemetaan test ke skenario penilaian

| Skenario | Test otomatis |
|---|---|
| Happy path dua UI | `test_a_integration::test_happy_path_dua_aplikasi`, `test_integration_broker::test_happy_path_rabbitmq_ke_kafka_lalu_status_operator` |
| REST B tidak tersedia / timeout | `test_a_api::test_menu_b_timeout_tidak_sukses_palsu`, `test_a_kitchen_client::test_rest_b_mati_504`, `test_rest_menu_error_dipetakan` |
| gRPC berhasil dan deadline terlampaui | `test_a_kitchen_client::test_grpc_berhasil_membawa_token_dan_correlation`, `test_grpc_deadline_terlampaui_504`, `test_a_api::test_grpc_gagal_pesanan_tidak_disimpan` |
| Worker B berhenti | `test_integration_broker::test_worker_pause_command_mengantre_lalu_diproses_saat_resume` |
| Pesan duplikat | `test_prepare_order::test_pesan_duplikat_tidak_menggandakan_efek_bisnis`, `test_integration_broker::test_duplikat_dari_broker_efek_bisnis_sekali`, `test_a_projection::test_event_duplikat_tidak_menggandakan_efek` |
| Retry habis / kontrak invalid | `test_prepare_order::test_retry_habis_menulis_event_failed_sekali`, `test_attempts_tersimpan_di_db_sehingga_restart_tidak_mereset`, `test_command_invalid_ditolak`, `test_integration_broker::test_command_invalid_masuk_queue_gagal` |
| Kafka replay | `test_a_projection::test_replay_membangun_read_model_terpisah_tanpa_dobel` |
| Version guard | `test_a_projection::test_versi_lama_tidak_menimpa_versi_baru`, `test_versi_terlewat_status_terbaru_menang`, `test_api::test_expected_version_usang_409_dan_tidak_menulis_event` |
| Outbox | `test_a_api::test_buat_pesanan_pending_dan_outbox_satu_transaksi`, `test_a_dispatcher::test_publish_gagal_tetap_pending`, `test_grpc_and_dispatcher::test_dispatcher_gagal_tetap_pending_dan_berhenti_agar_urutan_terjaga` |
| Akses tidak berwenang | `test_a_api::test_tanpa_login_ditolak`, `test_mahasiswa_lain_tidak_bisa_melihat_pesanan`, `test_api::test_login_salah_dan_tindakan_operator_tanpa_login_ditolak`, `test_api::test_menu_menolak_tanpa_service_token_yang_benar`, `test_a_integration::test_operator_b_tidak_bisa_pakai_token_mahasiswa` |
| Kontrak schema | `test_prepare_order::test_contoh_di_schema_kontrak_valid`, `test_a_projection::test_event_sesuai_schema_lolos_parse`, `test_event_invalid_ditolak` |
| Restart aplikasi | Manual (lihat di bawah) |

## Bukti manual dengan broker nyata

Dijalankan 2026-12-17 terhadap stack Compose lokal lewat REST API A dan B, RabbitMQ Management
API, dan `docker compose exec`.

| Skenario | Hasil |
|---|---|
| Happy path, telusuri `correlation_id` | ✅ `POST /v1/orders` → 202 `PENDING` → A melihat `ACCEPTED` v1 → operator `PREPARING` v2 → `READY` v3 → `PICKED_UP` v4. Timeline A: `PENDING, ACCEPTED, PREPARING, READY, PICKED_UP`. `correlation_id` sama di A dan B, muncul di 18 baris log app-a + app-b (gRPC, REST, outbox, dispatcher, worker, consumer, operator) |
| B dimatikan | ✅ `docker compose stop app-b`: `GET /v1/menu` A → **504** `KITCHEN_UNREACHABLE` "Layanan dapur tidak tersedia"; `POST /v1/orders` → **504** `KITCHEN_TIMEOUT` dalam 2,0 s. Tidak ada pesanan tersimpan. Setelah `start`, `/health/ready` kembali 200 |
| gRPC deadline (`GRPC_SIMULATED_DELAY_MS=3000`) | ✅ `POST /v1/orders` → **504** `KITCHEN_TIMEOUT` "Dapur tidak merespons dalam 2 detik" tepat 2,0 s. Setelah delay dikembalikan ke 0, pesanan → 202 |
| Worker dijeda | ✅ Pause → worker `PAUSED`, menu A tetap 200. Pesanan baru tetap `PENDING`, pesan menunggu di `dapur.prepare-order`. Resume → pesanan `ACCEPTED`, queue kembali 0 |
| Duplikat (`app.publish_test --copies 3`) | ✅ 3 publish terkonfirmasi broker, porsi MN-001 20 → 18 (qty 2, berkurang **sekali**). Log worker: 1× `ACCEPTED ... COMMIT, ACK`, 2× `DUPLIKAT (sudah PROCESSED), ACK tanpa efek bisnis` |
| Retry habis (`WORKER_SIMULATE_TRANSIENT_ERROR=1`) dan pemulihan | ✅ Pesanan A → `FAILED` v1. Di `dapur.prepare-order.failed`: `x-fail-reason=RETRY_EXHAUSTED`, `x-attempts=3`. Simulasi dimatikan, `app.requeue_failed --move-all --reason RETRY_EXHAUSTED` → pesanan menjadi `ACCEPTED` **v2** di A |
| Kafka replay (`app.replay`) | ✅ Group baru `pemesanan-a-replay-20261217-bukti025742`: 50 event dibaca, 0 duplikat, 0 invalid, 35 pesanan di read model replay. Dibandingkan dengan DB utama A: 8 dari 8 pesanan yang ada saat replay memiliki status dan versi yang sama. DB utama dan command bisnis tidak disentuh |
| Restart `docker compose restart app-a app-b` | ✅ Jumlah baris sebelum = sesudah. A: `orders` 8, `outbox_command` 8, `processed_events` 50. B: `kitchen_order` 34, `inbox` 34, `outbox_event` 49. Pesanan baru setelah restart diproses sampai `ACCEPTED` |
| Akses tidak berwenang | ✅ Semua **401**: pause worker tanpa token, antrean B dengan token mahasiswa, menu B tanpa service token, daftar pesanan A tanpa login, login operator dengan password salah |

Cuplikan log duplikat (app-b):

```text
INFO app_b.worker correlation_id=f94097d8-... transaction_id=6fb89fc3-... ACCEPTED queue_number=31 reason=None -> outbox, COMMIT, ACK
INFO app_b.worker correlation_id=f94097d8-... message_id=6cdf8c98-... DUPLIKAT (sudah PROCESSED), ACK tanpa efek bisnis
INFO app_b.worker correlation_id=f94097d8-... message_id=6cdf8c98-... DUPLIKAT (sudah PROCESSED), ACK tanpa efek bisnis
INFO app_b.dispatcher correlation_id=f94097d8-... event terkirim event_id=741681b6-... v1 ACCEPTED
```

Catatan:

- Jumlah pesanan di B lebih banyak daripada di A karena `app.publish_test` dan test integrasi
  B mengirim command langsung ke RabbitMQ tanpa lewat A.
- Angka antrean dari RabbitMQ Management API diperbarui berkala (beberapa detik), jadi bisa
  terlambat sesaat dibanding kondisi sebenarnya.
- Queue gagal masih berisi 4 pesan `INVALID_COMMAND` dari test integrasi (sengaja tidak
  dipulihkan karena isinya memang salah).
