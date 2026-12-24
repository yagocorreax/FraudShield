"""Kafka scoring worker with batched, idempotent Parquet persistence."""

from __future__ import annotations

import argparse
import json
import os
import signal
import sqlite3
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from fraudshield_contracts import TransactionEvent
from fraudshield_scoring import ScoringService


class PartitionedParquetDecisionSink:
    """Write immutable Parquet batches with a disk-backed idempotency index."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self.index_path = self.directory / "decision-index.sqlite3"
        self._index = sqlite3.connect(self.index_path, timeout=60)
        self._index.execute("PRAGMA journal_mode=WAL")
        self._index.execute("PRAGMA synchronous=FULL")
        # Keep a larger slice of the growing idempotency index hot in memory.
        self._index.execute("PRAGMA cache_size=-262144")
        self._index.execute(
            "CREATE TABLE IF NOT EXISTS decision_ids "
            "(decision_id TEXT PRIMARY KEY, part_name TEXT NOT NULL) WITHOUT ROWID"
        )
        self._index.execute(
            "CREATE TABLE IF NOT EXISTS decision_parts "
            "(part_name TEXT PRIMARY KEY, temp_name TEXT NOT NULL) WITHOUT ROWID"
        )
        self._index.execute(
            "CREATE TABLE IF NOT EXISTS sink_metadata "
            "(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID"
        )
        self._index.commit()
        self._recover_pending_parts()
        initialized = self._index.execute(
            "SELECT value FROM sink_metadata WHERE key='initialized'"
        ).fetchone()
        if initialized is None:
            self._build_index_from_existing_parts()

    def write_batch(self, payloads: Sequence[dict[str, Any]]) -> int:
        incoming_by_id: dict[str, dict[str, Any]] = {}
        for payload in payloads:
            decision_id = str(payload["decision_id"])
            incoming_by_id.setdefault(decision_id, payload)
        if not incoming_by_id:
            return 0

        existing: set[str] = set()
        identifiers = list(incoming_by_id)
        for start in range(0, len(identifiers), 10_000):
            chunk = identifiers[start : start + 10_000]
            placeholders = ",".join("?" for _ in chunk)
            existing.update(
                row[0]
                for row in self._index.execute(
                    f"SELECT decision_id FROM decision_ids WHERE decision_id IN ({placeholders})",
                    chunk,
                ).fetchall()
            )
        incoming = [payload for key, payload in incoming_by_id.items() if key not in existing]
        if not incoming:
            return 0

        part = self.directory / f"part-{uuid4().hex}.parquet"
        temporary = part.with_suffix(".parquet.tmp")
        try:
            pq.write_table(pa.Table.from_pylist(incoming), temporary, compression="snappy")
            self._index.execute("BEGIN IMMEDIATE")
            self._index.executemany(
                "INSERT OR IGNORE INTO decision_ids(decision_id, part_name) VALUES (?, ?)",
                [(str(payload["decision_id"]), part.name) for payload in incoming],
            )
            self._index.execute(
                "INSERT INTO decision_parts(part_name, temp_name) VALUES (?, ?)",
                (part.name, temporary.name),
            )
            self._index.commit()
            os.replace(temporary, part)
            self._index.execute("DELETE FROM decision_parts WHERE part_name=?", (part.name,))
            self._index.commit()
        finally:
            temporary.unlink(missing_ok=True)
        return len(incoming)

    def _recover_pending_parts(self) -> None:
        rows = self._index.execute(
            "SELECT part_name, temp_name FROM decision_parts"
        ).fetchall()
        for part_name, temp_name in rows:
            part = self.directory / part_name
            temporary = self.directory / temp_name
            if not part.exists() and temporary.exists():
                os.replace(temporary, part)
            if not part.exists():
                self._index.execute("DELETE FROM decision_ids WHERE part_name=?", (part_name,))
            self._index.execute("DELETE FROM decision_parts WHERE part_name=?", (part_name,))
        self._index.commit()

    def _build_index_from_existing_parts(self) -> None:
        parts = list(self.directory.glob("part-*.parquet"))
        if parts:
            connection = duckdb.connect()
            try:
                connection.execute(
                    "CREATE VIEW existing_decisions AS "
                    "SELECT decision_id FROM read_parquet("
                    f"'{(self.directory / 'part-*.parquet').resolve().as_posix()}')",
                )
                reader = connection.execute(
                    "SELECT decision_id FROM existing_decisions"
                ).fetch_record_batch(rows_per_batch=50_000)
                self._index.execute("BEGIN IMMEDIATE")
                for batch in reader:
                    self._index.executemany(
                        "INSERT OR IGNORE INTO decision_ids(decision_id, part_name) "
                        "VALUES (?, 'legacy')",
                        [(str(value),) for value in batch.column(0).to_pylist()],
                    )
                self._index.commit()
            except Exception:
                self._index.rollback()
                raise
            finally:
                connection.close()
        self._index.execute(
            "INSERT OR REPLACE INTO sink_metadata(key, value) VALUES ('initialized', '1')"
        )
        self._index.commit()

    def close(self) -> None:
        self._index.close()


EVENTS_PROCESSED = Counter("fraudshield_events_processed_total", "Committed transaction events")
EVENTS_FAILED = Counter("fraudshield_events_failed_total", "Failed transaction batches")
EVENT_LATENCY = Histogram(
    "fraudshield_event_processing_seconds", "Batch processing time from poll to commit"
)
REPLAY_LATENCY = Histogram(
    "fraudshield_replay_to_decision_seconds", "Time from replay publication to commit"
)
DECISIONS = Counter("fraudshield_decisions_total", "Committed decisions", ["decision"])
SINK_DURATION = Histogram("fraudshield_sink_write_seconds", "Parquet batch write duration")
BATCH_SIZE = Histogram(
    "fraudshield_batch_size",
    "Transactions committed per batch",
    buckets=(1, 10, 50, 100, 250, 500, 1000),
)
CONSUMER_BACKLOG = Gauge(
    "fraudshield_consumer_backlog", "Estimated unprocessed Kafka events", ["topic", "partition"]
)


class KafkaScoringWorker:
    def __init__(
        self,
        bootstrap_servers: str,
        model_path: Path,
        sink_directory: Path,
        *,
        metrics_port: int = 8000,
        batch_size: int = 25_000,
    ) -> None:
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": "fraudshield-scoring",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.subscribe(["transactions.raw"])
        self.producer = Producer(
            {"bootstrap.servers": bootstrap_servers, "enable.idempotence": True}
        )
        self.scorer = ScoringService(model_path)
        self.sink = PartitionedParquetDecisionSink(sink_directory)
        self.batch_size = batch_size
        start_http_server(metrics_port, addr="0.0.0.0")

    def process_batch(self, timeout: float = 1.0) -> int:
        messages = self.consumer.consume(num_messages=self.batch_size, timeout=timeout)
        if not messages:
            return 0
        if all(
            message.error() and message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART
            for message in messages
        ):
            # Kafka may report this briefly while an auto-created topic appears.
            return 0
        started = time.perf_counter()
        try:
            for message in messages:
                if message.error():
                    raise RuntimeError(str(message.error()))

            events = [TransactionEvent.model_validate_json(message.value()) for message in messages]
            results = self.scorer.score_many(events)
            scored: list[tuple[TransactionEvent, dict[str, Any]]] = []
            for event, result in zip(events, results, strict=True):
                payload = result.model_dump(mode="json")
                payload["decision_id"] = result.decision_id
                scored.append((event, payload))

            failures: list[str] = []
            for _, payload in scored:
                self.producer.produce(
                    "fraud.decisions",
                    key=payload["transaction_id"],
                    value=json.dumps(payload, separators=(",", ":")),
                    on_delivery=lambda error, _: failures.append(str(error)) if error else None,
                )
                self.producer.poll(0)
            remaining = self.producer.flush(60)
            if remaining or failures:
                raise RuntimeError(f"decision publication failed: {remaining} pending, {failures}")

            sink_started = time.perf_counter()
            self.sink.write_batch(
                [
                    {**payload, "replay_sent_at": event.replay_sent_at.isoformat()}
                    for event, payload in scored
                ]
            )
            SINK_DURATION.observe(time.perf_counter() - sink_started)
            self.consumer.commit(asynchronous=False)

            elapsed = time.perf_counter() - started
            committed_at = datetime.now(UTC)
            EVENTS_PROCESSED.inc(len(messages))
            BATCH_SIZE.observe(len(messages))
            EVENT_LATENCY.observe(elapsed)
            decision_counts: dict[str, int] = {}
            for event, payload in scored:
                REPLAY_LATENCY.observe(
                    max(0.0, (committed_at - event.replay_sent_at).total_seconds())
                )
                decision = payload["decision"]
                decision_counts[decision] = decision_counts.get(decision, 0) + 1
            for decision, count in decision_counts.items():
                DECISIONS.labels(decision=decision).inc(count)
            self._update_backlog(messages)
            return len(messages)
        except Exception:
            EVENTS_FAILED.inc()
            raise

    def _update_backlog(self, messages: Sequence[Any]) -> None:
        latest: dict[tuple[str, int], int] = {}
        for message in messages:
            key = (message.topic(), message.partition())
            latest[key] = max(latest.get(key, -1), message.offset())
        for (topic, partition), offset in latest.items():
            try:
                _, high = self.consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=2
                )
                CONSUMER_BACKLOG.labels(topic=topic, partition=str(partition)).set(
                    max(0, high - offset - 1)
                )
            except Exception:
                # Backlog sampling must never interrupt committed scoring.
                pass

    def close(self) -> None:
        self.consumer.close()
        self.sink.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--model", type=Path, default=Path("data/artifacts/m2/xgboost_v2.joblib"))
    parser.add_argument(
        "--sink-dir", type=Path, default=Path("data/artifacts/m3/tabformer_decisions")
    )
    parser.add_argument("--metrics-port", type=int, default=8000)
    parser.add_argument("--batch-size", type=int, default=25_000)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    worker = KafkaScoringWorker(
        args.bootstrap_servers,
        args.model,
        args.sink_dir,
        metrics_port=args.metrics_port,
        batch_size=args.batch_size,
    )
    running = True

    def stop(_signum: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while running:
            worker.process_batch()
    finally:
        worker.close()


if __name__ == "__main__":
    main()
