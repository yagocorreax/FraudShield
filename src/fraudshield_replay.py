"""Publish a reproducible IEEE-CIS replay to Kafka and record producer throughput."""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq
from confluent_kafka import Producer

from fraudshield_events import transaction_event_from_flat_row


def replay(
    source: Path,
    bootstrap_servers: str,
    count: int,
    run_id: str,
    batch_size: int = 500,
) -> dict[str, object]:
    parquet = pq.ParquetFile(source)
    if parquet.metadata.num_rows == 0:
        raise ValueError("replay source is empty")
    producer = Producer({"bootstrap.servers": bootstrap_servers, "enable.idempotence": True})
    delivered = 0
    failures: list[str] = []

    def delivery(error: object, _message: object) -> None:
        nonlocal delivered
        if error:
            failures.append(str(error))
        else:
            delivered += 1

    started = time.perf_counter()
    sent = 0
    cycle = 0
    while sent < count:
        for batch in parquet.iter_batches(batch_size=batch_size):
            for row in batch.to_pylist():
                if sent >= count:
                    break
                row["transaction_id"] = f"{row['transaction_id']}-{cycle}"
                row["correlation_id"] = f"{row['correlation_id']}-{cycle}"
                row["run_id"] = run_id
                event = transaction_event_from_flat_row(row, replay_sent_at=datetime.now(UTC))
                while True:
                    try:
                        producer.produce(
                            "transactions.raw",
                            key=event.transaction_id,
                            value=event.model_dump_json(),
                            on_delivery=delivery,
                        )
                        break
                    except BufferError:
                        producer.poll(1)
                sent += 1
                producer.poll(0)
            if producer.flush(60):
                raise RuntimeError("timed out publishing replay batch")
            if failures:
                raise RuntimeError(f"Kafka delivery failed: {failures[:3]}")
            if sent >= count:
                break
        cycle += 1

    duration = time.perf_counter() - started
    if delivered != count:
        raise RuntimeError(f"delivered {delivered} of {count} events")
    digest = hashlib.sha256()
    with source.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {
        "run_id": run_id,
        "source": str(source.resolve()),
        "source_sha256": digest.hexdigest(),
        "source_rows": parquet.metadata.num_rows,
        "events_requested": count,
        "events_delivered": delivered,
        "duration_seconds": duration,
        "producer_events_per_second": delivered / duration,
        "batch_size": batch_size,
        "bootstrap_servers": bootstrap_servers,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, default=Path("data/prepared/ieee-cis/replay.parquet")
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--events", type=int, required=True)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--run-id", default=f"m5-{uuid4().hex}")
    parser.add_argument("--report-dir", type=Path, default=Path("data/artifacts/m5"))
    args = parser.parse_args()
    if args.events < 1 or args.batch_size < 1:
        parser.error("--events and --batch-size must be positive")
    report = replay(args.source, args.bootstrap_servers, args.events, args.run_id, args.batch_size)
    args.report_dir.mkdir(parents=True, exist_ok=True)
    path = args.report_dir / f"replay-{args.run_id}.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Report: {path}")


if __name__ == "__main__":
    main()
