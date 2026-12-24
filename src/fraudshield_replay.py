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


def replay(
    source: Path,
    bootstrap_servers: str,
    count: int,
    run_id: str,
    batch_size: int = 10_000,
    target_rate: float | None = None,
) -> dict[str, object]:
    if target_rate is not None and target_rate <= 0:
        raise ValueError("target_rate must be positive")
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
    last_flushed = 0
    cycle = 0
    while sent < count:
        for batch in parquet.iter_batches(batch_size=batch_size):
            for row in batch.to_pylist():
                if sent >= count:
                    break
                # Replay Parquet is a trusted output of the preparation pipeline.
                # Build the wire contract directly to avoid a Pydantic model per row.
                metadata = {
                    "schema_version",
                    "transaction_id",
                    "source_transaction_dt",
                    "run_id",
                    "correlation_id",
                }
                row["transaction_id"] = f"{row['transaction_id']}-{cycle}"
                row["correlation_id"] = f"{row['correlation_id']}-{cycle}"
                row["run_id"] = run_id
                payload = {
                    "schema_version": row["schema_version"],
                    "transaction_id": row["transaction_id"],
                    "source_transaction_dt": int(row["source_transaction_dt"]),
                    "replay_sent_at": datetime.now(UTC).isoformat(),
                    "correlation_id": row["correlation_id"],
                    "run_id": run_id,
                    "features": {
                        name: value for name, value in row.items() if name not in metadata
                    },
                }
                while True:
                    try:
                        producer.produce(
                            "transactions.raw",
                            key=payload["transaction_id"],
                            value=json.dumps(payload, separators=(",", ":")),
                            on_delivery=delivery,
                        )
                        break
                    except BufferError:
                        producer.poll(1)
                sent += 1
                producer.poll(0)
            if sent - last_flushed >= batch_size:
                if producer.flush(60):
                    raise RuntimeError("timed out publishing replay batch")
                last_flushed = sent
                if target_rate is not None:
                    remaining = started + (sent / target_rate) - time.perf_counter()
                    if remaining > 0:
                        time.sleep(remaining)
            if failures:
                raise RuntimeError(f"Kafka delivery failed: {failures[:3]}")
            if sent >= count:
                break
        cycle += 1

    if producer.flush(60):
        raise RuntimeError("timed out publishing final replay batch")
    if target_rate is not None and sent > last_flushed:
        remaining = started + (sent / target_rate) - time.perf_counter()
        if remaining > 0:
            time.sleep(remaining)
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
        "target_rate_events_per_second": target_rate,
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
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument(
        "--target-rate",
        type=float,
        help="pace replay to this average number of events per second",
    )
    parser.add_argument("--run-id", default=f"m5-{uuid4().hex}")
    parser.add_argument("--report-dir", type=Path, default=Path("data/artifacts/m5"))
    args = parser.parse_args()
    if (
        args.events < 1
        or args.batch_size < 1
        or (args.target_rate is not None and args.target_rate <= 0)
    ):
        parser.error("--events, --batch-size, and --target-rate must be positive")
    report = replay(
        args.source,
        args.bootstrap_servers,
        args.events,
        args.run_id,
        args.batch_size,
        args.target_rate,
    )
    args.report_dir.mkdir(parents=True, exist_ok=True)
    path = args.report_dir / f"replay-{args.run_id}.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Report: {path}")


if __name__ == "__main__":
    main()
