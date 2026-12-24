"""Wait for a replay run to finish in Parquet and write a load-test report."""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb


def summarize(sink_directory: Path, run_id: str) -> dict[str, object]:
    parts = sink_directory / "part-*.parquet"
    if not any(sink_directory.glob("part-*.parquet")):
        return {"rows": 0, "unique_decisions": 0, "unique_transactions": 0}
    connection = duckdb.connect()
    try:
        row = connection.execute(
            """
            SELECT count(*) AS rows,
                   count(DISTINCT decision_id) AS unique_decisions,
                   count(DISTINCT transaction_id) AS unique_transactions,
                   min(replay_sent_at::TIMESTAMP) AS first_replay,
                   max(processed_at::TIMESTAMP) AS last_decision,
                   quantile_cont(
                       epoch(processed_at::TIMESTAMP)
                       - epoch(replay_sent_at::TIMESTAMP),
                       [0.5, 0.95, 0.99]
                   ) AS latency_seconds
            FROM read_parquet(?)
            WHERE run_id = ?
            """,
            [str(parts), run_id],
        ).fetchone()
    finally:
        connection.close()
    count, decisions, transactions, first, last, quantiles = row
    result: dict[str, object] = {
        "rows": count,
        "unique_decisions": decisions,
        "unique_transactions": transactions,
    }
    if count:
        duration = (last - first).total_seconds()
        result.update(
            {
                "first_replay_utc": first.replace(tzinfo=UTC).isoformat(),
                "last_decision_utc": last.replace(tzinfo=UTC).isoformat(),
                "pipeline_duration_seconds": duration,
                "pipeline_events_per_second": count / duration if duration > 0 else None,
                "replay_to_decision_p50_seconds": quantiles[0],
                "replay_to_decision_p95_seconds": quantiles[1],
                "replay_to_decision_p99_seconds": quantiles[2],
            }
        )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected", type=int, required=True)
    parser.add_argument(
        "--sink-dir", type=Path, default=Path("data/artifacts/m3/tabformer_decisions")
    )
    parser.add_argument("--report-dir", type=Path, default=Path("data/artifacts/m5"))
    parser.add_argument("--timeout-seconds", type=int, default=3600)
    args = parser.parse_args()
    if args.expected < 1 or args.timeout_seconds < 1:
        parser.error("--expected and --timeout-seconds must be positive")
    deadline = time.monotonic() + args.timeout_seconds
    while True:
        report = summarize(args.sink_dir, args.run_id)
        if report["rows"] >= args.expected:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"only {report['rows']} of {args.expected} decisions persisted")
        time.sleep(10)
    if report["rows"] != args.expected or report["unique_decisions"] != args.expected:
        raise RuntimeError(f"unexpected decision count or duplicates: {report}")
    report.update(
        {
            "run_id": args.run_id,
            "expected": args.expected,
            "completed_at_utc": datetime.now(UTC).isoformat(),
            "latency_definition": (
                "replay_sent_at to decision creation; "
                "excludes Parquet write and offset commit"
            ),
        }
    )
    args.report_dir.mkdir(parents=True, exist_ok=True)
    path = args.report_dir / f"benchmark-{args.run_id}.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Report: {path}")


if __name__ == "__main__":
    main()
