from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from confluent_kafka import KafkaError

from fraudshield_benchmark import summarize
from fraudshield_contracts import Decision, FraudDecision, TransactionEvent
from fraudshield_worker import KafkaScoringWorker, PartitionedParquetDecisionSink


def test_partitioned_sink_deduplicates_across_batches_and_restart(tmp_path: Path) -> None:
    sink = PartitionedParquetDecisionSink(tmp_path)
    first = {"decision_id": "d1", "transaction_id": "t1", "decision": "REVIEW"}
    second = {"decision_id": "d2", "transaction_id": "t2", "decision": "BLOCK"}
    assert sink.write_batch([first, first, second]) == 2
    assert PartitionedParquetDecisionSink(tmp_path).write_batch([first, second]) == 0
    third = {"decision_id": "d3", "transaction_id": "t3", "decision": "APPROVE"}
    assert PartitionedParquetDecisionSink(tmp_path).write_batch([second, third]) == 1

    connection = duckdb.connect()
    try:
        ids = connection.execute(
            "SELECT decision_id FROM read_parquet(?) ORDER BY decision_id",
            [str(tmp_path / "part-*.parquet")],
        ).fetchall()
    finally:
        connection.close()
    assert ids == [("d1",), ("d2",), ("d3",)]


def test_worker_waits_for_auto_created_topic() -> None:
    class TransientError:
        def code(self):
            return KafkaError.UNKNOWN_TOPIC_OR_PART

    class Message:
        def error(self):
            return TransientError()

    class Consumer:
        def consume(self, **_kwargs):
            return [Message()]

    worker = KafkaScoringWorker.__new__(KafkaScoringWorker)
    worker.consumer = Consumer()
    worker.batch_size = 10
    assert worker.process_batch() == 0


def test_worker_commits_only_after_publication_and_sink_write() -> None:
    order: list[str] = []
    event = TransactionEvent(
        transaction_id="t1",
        source_transaction_dt=1,
        replay_sent_at=datetime.now(UTC),
        correlation_id="c1",
        run_id="r1",
        features={"TransactionAmt": 12.0},
    )

    class Message:
        def error(self):
            return None

        def value(self):
            return event.model_dump_json()

        def topic(self):
            return "transactions.raw"

        def partition(self):
            return 0

        def offset(self):
            return 0

    class Consumer:
        def consume(self, **_kwargs):
            return [Message()]

        def commit(self, **_kwargs):
            order.append("commit")

        def get_watermark_offsets(self, *_args, **_kwargs):
            return 0, 1

    class Producer:
        def produce(self, _topic, **kwargs):
            order.append("produce")
            kwargs["on_delivery"](None, None)

        def poll(self, _timeout):
            return 0

        def flush(self, _timeout):
            order.append("flush")
            return 0

    class Scorer:
        def score_many(self, events):
            assert len(events) == 1
            return [
                FraudDecision(
                    transaction_id="t1",
                    correlation_id="c1",
                    run_id="r1",
                    model_version="test",
                    fraud_score=0.1,
                    decision=Decision.APPROVE,
                    processed_at=datetime.now(UTC),
                )
            ]

    class Sink:
        def write_batch(self, _payloads):
            order.append("write")
            return 1

    worker = KafkaScoringWorker.__new__(KafkaScoringWorker)
    worker.consumer = Consumer()
    worker.producer = Producer()
    worker.scorer = Scorer()
    worker.sink = Sink()
    worker.batch_size = 10
    assert worker.process_batch() == 1
    assert order == ["produce", "flush", "write", "commit"]

    order.clear()

    class BrokenSink:
        def write_batch(self, _payloads):
            raise OSError("disk failure")

    worker.sink = BrokenSink()
    with pytest.raises(OSError, match="disk failure"):
        worker.process_batch()
    assert "commit" not in order


def test_benchmark_summarizes_one_run(tmp_path: Path) -> None:
    sink = PartitionedParquetDecisionSink(tmp_path)
    sink.write_batch(
        [
            {
                "decision_id": f"d{i}",
                "transaction_id": f"t{i}",
                "run_id": "target" if i < 2 else "other",
                "replay_sent_at": "2026-12-23T12:00:00+00:00",
                "processed_at": f"2026-12-23T12:00:0{i + 1}+00:00",
            }
            for i in range(3)
        ]
    )
    report = summarize(tmp_path, "target")
    assert report["rows"] == 2
    assert report["unique_decisions"] == 2
    assert report["unique_transactions"] == 2
    assert report["replay_to_decision_p50_seconds"] == pytest.approx(1.5)
