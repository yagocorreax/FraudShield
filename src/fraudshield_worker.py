"""Kafka scoring worker with batched, idempotent Parquet persistence."""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from fraudshield_contracts import TransactionEvent
from fraudshield_scoring import ScoringService


class PartitionedParquetDecisionSink:
    """Write immutable batches and rebuild the decision ID index after a restart."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self._known: set[str] = set()
        for part in self.directory.glob("part-*.parquet"):
            ids = pq.read_table(part, columns=["decision_id"])["decision_id"].to_pylist()
            self._known.update(ids)

    def write_batch(self, payloads: Sequence[dict[str, Any]]) -> int:
        incoming: list[dict[str, Any]] = []
        fresh: set[str] = set()
        for payload in payloads:
            decision_id = str(payload["decision_id"])
            if decision_id not in self._known and decision_id not in fresh:
                incoming.append(payload)
                fresh.add(decision_id)
        if not incoming:
            return 0
        part = self.directory / f"part-{uuid4().hex}.parquet"
        temporary = part.with_suffix(".parquet.tmp")
        try:
            pq.write_table(pa.Table.from_pylist(incoming), temporary, compression="zstd")
            os.replace(temporary, part)
        finally:
            temporary.unlink(missing_ok=True)
        self._known.update(fresh)
        return len(incoming)


EVENTS_PROCESSED = Counter("fraudshield_events_processed_total", "Committed transaction events")
EVENTS_FAILED = Counter("fraudshield_events_failed_total", "Failed transaction batches")
EVENT_LATENCY = Histogram("fraudshield_event_processing_seconds", "Time from poll to commit")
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
        batch_size: int = 1000,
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
            for event, payload in scored:
                EVENT_LATENCY.observe(elapsed)
                REPLAY_LATENCY.observe(
                    max(0.0, (committed_at - event.replay_sent_at).total_seconds())
                )
                DECISIONS.labels(decision=payload["decision"]).inc()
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--model", type=Path, default=Path("data/artifacts/m2/xgboost_v2.joblib"))
    parser.add_argument(
        "--sink-dir", type=Path, default=Path("data/artifacts/m3/decisions_batches")
    )
    parser.add_argument("--metrics-port", type=int, default=8000)
    parser.add_argument("--batch-size", type=int, default=1000)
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
