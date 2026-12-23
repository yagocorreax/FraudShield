"""Kafka scoring worker with an idempotent local Parquet decision sink."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from prometheus_client import Counter, Histogram, start_http_server
from confluent_kafka import Consumer, Producer

from fraudshield_contracts import TransactionEvent
from fraudshield_scoring import ScoringService


class ParquetDecisionSink:
    """Append decisions to a partition-local Parquet file without duplicate IDs."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, payload: dict[str, Any]) -> None:
        connection = duckdb.connect()
        try:
            if self.path.exists():
                connection.execute("CREATE TABLE prior AS SELECT * FROM read_parquet(?)", [str(self.path)])
                duplicate = connection.execute("SELECT count(*) FROM prior WHERE decision_id = ?", [payload["decision_id"]]).fetchone()[0]
                if duplicate:
                    return
            else:
                connection.execute("CREATE TABLE prior AS SELECT * FROM (SELECT NULL::VARCHAR AS decision_id) WHERE false")
            connection.register("incoming_frame", __import__("pandas").DataFrame([payload]))
            connection.execute("CREATE TABLE incoming AS SELECT * FROM incoming_frame")
            connection.execute("COPY (SELECT * FROM prior UNION ALL BY NAME SELECT * FROM incoming) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(self.path)])
        finally:
            connection.close()


EVENTS_PROCESSED = Counter("fraudshield_events_processed_total", "Processed transaction events")
EVENTS_FAILED = Counter("fraudshield_events_failed_total", "Failed transaction events")
EVENT_LATENCY = Histogram("fraudshield_event_processing_seconds", "End-to-end processing time")


class KafkaScoringWorker:
    def __init__(self, bootstrap_servers: str, model_path: Path, sink_path: Path) -> None:
        start_http_server(8000)
        self.consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "fraudshield-scoring", "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        self.consumer.subscribe(["transactions.raw"])
        self.producer = Producer({"bootstrap.servers": bootstrap_servers, "enable.idempotence": True})
        self.scorer = ScoringService(model_path)
        self.sink = ParquetDecisionSink(sink_path)

    def process_one(self, timeout: float = 1.0) -> bool:
        message = self.consumer.poll(timeout)
        if message is None:
            return False
        if message.error():
            EVENTS_FAILED.inc()
            raise RuntimeError(str(message.error()))
        started = time.perf_counter()
        try:
            event = TransactionEvent.model_validate_json(message.value())
            result = self.scorer.score(event)
            payload = result.model_dump(mode="json")
            payload["decision_id"] = result.decision_id
            delivery: list[Exception | None] = []
            self.producer.produce(
                "fraud.decisions", key=result.transaction_id, value=json.dumps(payload),
                on_delivery=lambda error, _: delivery.append(error),
            )
            self.producer.flush()
            if not delivery or delivery[0] is not None:
                raise RuntimeError("decision publication failed")
            self.sink.write(payload)
            self.consumer.commit(message=message, asynchronous=False)
            EVENTS_PROCESSED.inc()
            EVENT_LATENCY.observe(time.perf_counter() - started)
            return True
        except Exception:
            EVENTS_FAILED.inc()
            raise

    def close(self) -> None:
        self.consumer.close()



