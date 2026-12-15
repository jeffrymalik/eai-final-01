"""Baca isi topic order.status.changed dari awal (tanpa consumer group, tidak commit offset)
dan validasi tiap event terhadap schema kontrak. Untuk uji & demo B.

    docker compose exec app-b python -m app.kafka_peek
    docker compose exec app-b python -m app.kafka_peek --transaction-id <uuid>
"""

import argparse
import asyncio
import json
import os
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker


async def run(bootstrap: str, topic: str, contracts_dir: str, txid: str | None) -> None:
    schema = json.loads((Path(contracts_dir) / "messages" / "order-status-changed.v1.schema.json").read_text())
    validator = Draft202012Validator(schema, format_checker=FormatChecker())

    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False, group_id=None)
    await consumer.start()
    try:
        # Tanpa consumer group, metadata partition belum dimuat: minta pembaruan metadata dulu.
        await consumer._client.force_metadata_update()  # noqa: SLF001 - alat uji, bukan kode produksi
        partitions = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
        consumer.assign(partitions)
        await consumer.seek_to_beginning(*partitions)
        end = await consumer.end_offsets(partitions)
        total = invalid = 0

        async def behind() -> bool:
            for tp in partitions:
                if await consumer.position(tp) < end[tp]:
                    return True
            return False

        while await behind():
            batch = await consumer.getmany(timeout_ms=2000)
            for tp, records in sorted(batch.items(), key=lambda x: x[0].partition):
                for r in records:
                    event = json.loads(r.value)
                    if txid and event.get("transaction_id") != txid:
                        continue
                    total += 1
                    errors = [e.message for e in validator.iter_errors(event)]
                    invalid += bool(errors)
                    key = r.key.decode() if r.key else None
                    d = event.get("data", {})
                    print(f"p{tp.partition} off={r.offset:<3} tx={key[:8] if key else '-'} "
                          f"key_ok={key == event.get('transaction_id')} v{event.get('aggregate_version')} "
                          f"{d.get('previous_status')}->{d.get('status')} q={d.get('queue_number')} "
                          f"reason={d.get('reason')} schema={'OK' if not errors else 'INVALID ' + errors[0]}")
        print(f"total {total} event, {invalid} tidak sesuai schema")
    finally:
        await consumer.stop()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--transaction-id")
    args = p.parse_args()
    asyncio.run(run(
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        os.environ.get("KAFKA_TOPIC_STATUS", "order.status.changed"),
        os.environ.get("CONTRACTS_DIR", "/contracts"),
        args.transaction_id,
    ))


if __name__ == "__main__":
    main()
