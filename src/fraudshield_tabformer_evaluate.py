"""Evaluate the locked TabFormer model once on its temporal holdout."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import joblib
import numpy as np
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score, precision_score, recall_score


def evaluate(
    model_path: Path,
    test_path: Path,
    output: Path,
    policy_path: Path | None = None,
) -> dict[str, object]:
    model = joblib.load(model_path)
    selected_policy_path = policy_path or model_path.with_suffix(".policy.json")
    policy = json.loads(selected_policy_path.read_text(encoding="utf-8"))
    if policy.get("model_version") != model.name:
        raise ValueError("policy model_version does not match the model")
    if policy.get("feature_schema_hash") != model.feature_schema_hash:
        raise ValueError("policy feature schema does not match the model")
    parquet = pq.ParquetFile(test_path)
    labels_parts: list[np.ndarray] = []
    scores_parts: list[np.ndarray] = []
    columns = [*model.feature_columns, "isFraud"]
    for batch in parquet.iter_batches(batch_size=100_000, columns=columns):
        frame = batch.to_pandas()
        labels_parts.append(frame.pop("isFraud").to_numpy(dtype=np.uint8))
        scores_parts.append(model.predict_proba(frame))
    labels = np.concatenate(labels_parts)
    scores = np.concatenate(scores_parts)
    review = float(policy["review_threshold"])
    block = float(policy["block_threshold"])
    decisions = np.where(scores >= block, "BLOCK", np.where(scores >= review, "REVIEW", "APPROVE"))
    groups: dict[str, dict[str, int]] = {}
    for decision in ("APPROVE", "REVIEW", "BLOCK"):
        mask = decisions == decision
        groups[decision] = {
            "total": int(mask.sum()),
            "fraud": int(labels[mask].sum()),
            "legitimate": int(mask.sum() - labels[mask].sum()),
        }
    block_mask = decisions == "BLOCK"
    alert_mask = decisions != "APPROVE"
    report: dict[str, object] = {
        "created_at_utc": datetime.now(UTC).isoformat(),
        "model_version": model.name,
        "split": "temporal_test",
        "rows": int(labels.size),
        "fraud_rows": int(labels.sum()),
        "fraud_rate": float(labels.mean()),
        "pr_auc": float(average_precision_score(labels, scores)),
        "review_threshold": review,
        "block_threshold": block,
        "review_budget_fraction": policy.get("review_budget_fraction"),
        "block_precision_target": policy.get("block_precision_target"),
        "decisions": groups,
        "block_precision": float(precision_score(labels, block_mask, zero_division=0)),
        "block_recall": float(recall_score(labels, block_mask, zero_division=0)),
        "alert_precision": float(precision_score(labels, alert_mask, zero_division=0)),
        "alert_recall": float(recall_score(labels, alert_mask, zero_division=0)),
        "test_used_for_model_or_policy_selection": False,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model", type=Path, default=Path("data/artifacts/m2/xgboost_tabformer_v1.joblib")
    )
    parser.add_argument("--test", type=Path, default=Path("data/prepared/tabformer/test.parquet"))
    parser.add_argument(
        "--output", type=Path, default=Path("data/artifacts/m2/tabformer_test_evaluation.json")
    )
    parser.add_argument(
        "--policy",
        type=Path,
        help="candidate policy to evaluate without replacing the active policy",
    )
    args = parser.parse_args()
    print(json.dumps(evaluate(args.model, args.test, args.output, args.policy), indent=2))


if __name__ == "__main__":
    main()
