"""Prepare the IBM TabFormer transactions as ordered, non-overlapping splits."""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb


def prepare(
    source: Path,
    output: Path,
    train_rows: int = 5_000_000,
    validation_rows: int = 5_000_000,
    threads: int = 4,
    memory_limit: str = "8GB",
) -> dict[str, object]:
    source = source.resolve()
    output = output.resolve()
    if not source.is_file():
        raise FileNotFoundError(source)
    if output.exists():
        raise FileExistsError(f"output already exists: {output}")
    if train_rows < 1 or validation_rows < 1:
        raise ValueError("train_rows and validation_rows must be positive")

    staging = output.with_name(f".{output.name}.staging")
    if staging.exists():
        raise FileExistsError(f"staging path already exists: {staging}")
    staging.mkdir(parents=True)
    ordered = staging / "ordered.parquet"
    connection = duckdb.connect()
    connection.execute(f"SET threads = {threads}")
    connection.execute(f"SET memory_limit = '{memory_limit}'")
    connection.execute(f"SET temp_directory = '{(staging / 'spill').as_posix()}'")
    (staging / "spill").mkdir()
    try:
        connection.execute(
            f"""
            COPY (
                WITH raw AS (
                    SELECT *,
                        make_timestamp(
                            CAST(Year AS INTEGER), CAST(Month AS INTEGER),
                            CAST(Day AS INTEGER), hour(Time), minute(Time), second(Time)
                        ) AS transaction_timestamp,
                        TRY_CAST(regexp_replace(Amount, '[^0-9.-]', '', 'g') AS DOUBLE)
                            AS amount_numeric
                    FROM read_csv_auto('{source.as_posix()}', header=true, sample_size=100000)
                ), numbered AS (
                    SELECT
                        row_number() OVER (
                            ORDER BY transaction_timestamp, "User", Card,
                                     "Merchant Name", MCC, "Amount"
                        ) AS transaction_id,
                        epoch(transaction_timestamp)::BIGINT AS source_transaction_dt,
                        "User"::BIGINT AS user_id,
                        Card::BIGINT AS card_id,
                        amount_numeric AS amount,
                        "Use Chip" AS use_chip,
                        "Merchant Name"::BIGINT AS merchant_name,
                        "Merchant City" AS merchant_city,
                        "Merchant State" AS merchant_state,
                        Zip::DOUBLE AS zip,
                        MCC::BIGINT AS mcc,
                        "Errors?" AS errors,
                        hour(Time)::UTINYINT AS transaction_hour,
                        dayofweek(transaction_timestamp)::UTINYINT AS day_of_week,
                        month(transaction_timestamp)::UTINYINT AS month,
                        "Is Fraud?"::UTINYINT AS isFraud
                    FROM raw
                )
                SELECT * FROM numbered ORDER BY transaction_id
            ) TO '{ordered.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        total_query = connection.execute(
            f"SELECT count(*) FROM read_parquet('{ordered.as_posix()}')"
        )
        total = int(total_query.fetchone()[0])
        test_rows = total - train_rows - validation_rows
        if test_rows < 1:
            raise ValueError(
                f"dataset has {total} rows; requested splits need more than "
                f"{train_rows + validation_rows}"
            )

        split_ranges = {
            "train": (1, train_rows),
            "validation": (train_rows + 1, train_rows + validation_rows),
            "test": (train_rows + validation_rows + 1, total),
        }
        split_stats: dict[str, dict[str, int | float]] = {}
        for name, (start, end) in split_ranges.items():
            path = staging / f"{name}.parquet"
            connection.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{ordered.as_posix()}')
                    WHERE transaction_id BETWEEN {start} AND {end}
                    ORDER BY transaction_id
                ) TO '{path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
            values = connection.execute(
                f"""
                SELECT
                    count(*), sum(isFraud),
                    min(source_transaction_dt), max(source_transaction_dt)
                FROM read_parquet('{path.as_posix()}')
                """
            ).fetchone()
            split_stats[name] = {
                "rows": int(values[0]),
                "fraud_rows": int(values[1] or 0),
                "fraud_rate": float((values[1] or 0) / values[0]),
                "source_transaction_dt_min": int(values[2]),
                "source_transaction_dt_max": int(values[3]),
            }

        test_start, test_end = split_ranges["test"]
        connection.execute(
            f"""
            COPY (
                SELECT transaction_id, isFraud FROM read_parquet('{ordered.as_posix()}')
                WHERE transaction_id BETWEEN {test_start} AND {test_end}
                ORDER BY transaction_id
            ) TO '{(staging / 'test_labels.parquet').as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        connection.execute(
            f"""
            COPY (
                SELECT
                    2::INTEGER AS schema_version,
                    'tb-' || transaction_id::VARCHAR AS transaction_id,
                    source_transaction_dt,
                    'tabformer-prepared' AS run_id,
                    'corr-tb-' || transaction_id::VARCHAR AS correlation_id,
                    * EXCLUDE (transaction_id, source_transaction_dt, isFraud)
                FROM read_parquet('{ordered.as_posix()}')
                WHERE transaction_id BETWEEN {test_start} AND {test_end}
                ORDER BY transaction_id
            ) TO '{(staging / 'replay.parquet').as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )
        ordered.unlink()
        shutil.rmtree(staging / "spill", ignore_errors=True)
        report: dict[str, object] = {
            "format": "fraudshield-tabformer-preparation-v1",
            "created_at_utc": datetime.now(UTC).isoformat(),
            "source": str(source),
            "source_rows": total,
            "source_label_column": "Is Fraud?",
            "label_mapping": {"No": 0, "Yes": 1},
            "order": [
                "calendar timestamp",
                "user_id",
                "card_id",
                "merchant_name",
                "mcc",
                "amount",
            ],
            "split_ranges": {
                name: {"first_row": lo, "last_row": hi}
                for name, (lo, hi) in split_ranges.items()
            },
            "splits": split_stats,
            "replay_rows": test_rows,
            "features_exclude": ["transaction_id", "source_transaction_dt", "isFraud"],
            "configuration": {"threads": threads, "memory_limit": memory_limit},
        }
        (staging / "manifest.json").write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8"
        )
        output.parent.mkdir(parents=True, exist_ok=True)
        staging.rename(output)
        return report
    except Exception:
        connection.close()
        shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        if connection:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, default=Path("data/input/tabformer/card_transaction.v1.csv")
    )
    parser.add_argument(
        "--output", type=Path, default=Path("data/prepared/tabformer")
    )
    parser.add_argument("--train-rows", type=int, default=5_000_000)
    parser.add_argument("--validation-rows", type=int, default=5_000_000)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="8GB")
    args = parser.parse_args()
    print(
        json.dumps(
            prepare(
                args.source,
                args.output,
                args.train_rows,
                args.validation_rows,
                args.threads,
                args.memory_limit,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
