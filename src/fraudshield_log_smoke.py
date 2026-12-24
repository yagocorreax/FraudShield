"""Run a small live smoke of the local object-store and queue log path."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from fraudshield_log_pipeline import LogPipeline, S3ObjectStore, SqsQueue


def run_smoke(
    s3_endpoint: str,
    sqs_endpoint: str,
    bucket: str,
    run_id: str,
) -> dict[str, object]:
    store = S3ObjectStore(s3_endpoint, bucket, "fraudshield", "fraudshield-secret")
    store.ensure_bucket()
    queue = SqsQueue(sqs_endpoint)
    pipeline = LogPipeline(store, queue)
    prefix = f"logs/raw/m8-smoke/{run_id}/"

    direct_key = prefix + "direct.jsonl"
    direct_body = b'{"event":"direct","run_id":"' + run_id.encode() + b'"}\n'
    pipeline.ingest(direct_key, direct_body)
    if not pipeline.process_one():
        raise RuntimeError("queue did not return the directly ingested log")
    direct_marker = "logs/curated/" + hashlib.sha256(direct_key.encode()).hexdigest() + ".jsonl"
    direct_curated = store.get(direct_marker)
    direct_expected = json.dumps(
        json.loads(direct_body), sort_keys=True, separators=(",", ":")
    ).encode() + b"\n"
    if direct_curated != direct_expected:
        raise RuntimeError("direct log was not normalized into the curated object")

    orphan_key = prefix + "orphan.jsonl"
    orphan_body = b'{"event":"recovered","run_id":"' + run_id.encode() + b'"}\n'
    store.put(orphan_key, orphan_body)
    recovered = pipeline.reconcile(raw_prefix=prefix)
    if recovered != 1 or not pipeline.process_one():
        raise RuntimeError("reconciliation did not enqueue and process the orphan log")
    orphan_marker = "logs/curated/" + hashlib.sha256(orphan_key.encode()).hexdigest() + ".jsonl"
    orphan_curated = store.get(orphan_marker)
    orphan_expected = json.dumps(
        json.loads(orphan_body), sort_keys=True, separators=(",", ":")
    ).encode() + b"\n"
    if orphan_curated != orphan_expected:
        raise RuntimeError("reconciled log was not normalized into the curated object")
    if pipeline.reconcile(raw_prefix=prefix) != 0:
        raise RuntimeError("reconciliation was not idempotent after curation")

    return {
        "created_at_utc": datetime.now(UTC).isoformat(),
        "run_id": run_id,
        "bucket": bucket,
        "raw_prefix": prefix,
        "checks": {
            "direct_ingest_and_normalization": True,
            "orphan_reconciliation": True,
            "reconciliation_idempotency": True,
        },
        "objects_left_in_local_store": [direct_key, direct_marker, orphan_key, orphan_marker],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s3-endpoint", default="http://localhost:8333")
    parser.add_argument("--sqs-endpoint", default="http://localhost:9324")
    parser.add_argument("--bucket", default="fraudshield-logs")
    parser.add_argument("--run-id", default=f"m8-{uuid4().hex[:12]}")
    parser.add_argument("--output", type=Path, default=Path("data/artifacts/m4/log-smoke.json"))
    args = parser.parse_args()
    report = run_smoke(args.s3_endpoint, args.sqs_endpoint, args.bucket, args.run_id)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print(f"Report: {args.output}")


if __name__ == "__main__":
    main()
