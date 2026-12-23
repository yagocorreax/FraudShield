from pathlib import Path

import duckdb

from fraudshield_stream import ParquetDecisionSink


def test_parquet_sink_is_idempotent_by_decision_id(tmp_path: Path) -> None:
    target = tmp_path / "decisions.parquet"
    sink = ParquetDecisionSink(target)
    record = {"decision_id": "d1", "transaction_id": "t1", "decision": "REVIEW"}

    sink.write(record)
    sink.write(record)

    connection = duckdb.connect()
    try:
        rows = connection.execute("SELECT * FROM read_parquet(?)", [str(target)]).fetchall()
    finally:
        connection.close()
    assert len(rows) == 1
