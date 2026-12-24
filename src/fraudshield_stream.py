"""Legacy M3 single-file Parquet decision sink."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb


class ParquetDecisionSink:
    """Append decisions to a partition-local Parquet file without duplicate IDs."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, payload: dict[str, Any]) -> None:
        connection = duckdb.connect()
        try:
            if self.path.exists():
                connection.execute(
                    "CREATE TABLE prior AS SELECT * FROM read_parquet(?)", [str(self.path)]
                )
                duplicate = connection.execute(
                    "SELECT count(*) FROM prior WHERE decision_id = ?", [payload["decision_id"]]
                ).fetchone()[0]
                if duplicate:
                    return
            else:
                connection.execute(
                    "CREATE TABLE prior AS SELECT * FROM "
                    "(SELECT NULL::VARCHAR AS decision_id) WHERE false"
                )
            connection.register("incoming_frame", __import__("pandas").DataFrame([payload]))
            connection.execute("CREATE TABLE incoming AS SELECT * FROM incoming_frame")
            connection.execute(
                "COPY (SELECT * FROM prior UNION ALL BY NAME SELECT * FROM incoming) "
                "TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                [str(self.path)],
            )
        finally:
            connection.close()
