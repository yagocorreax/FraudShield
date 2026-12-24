"""Report the locked models on the same temporal test split."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from sklearn.metrics import average_precision_score, f1_score, precision_score, recall_score

from fraudshield_scoring import ScoringService
from fraudshield_train import _load_test_for_final_evaluation


def _metrics(service: ScoringService, features, labels: np.ndarray) -> dict:
    scores = service.model.predict_proba(features)
    decisions = np.where(
        scores >= service.block_threshold,
        "BLOCK",
        np.where(scores >= service.review_threshold, "REVIEW", "APPROVE"),
    )
    groups = {}
    for name in ("APPROVE", "REVIEW", "BLOCK"):
        mask = decisions == name
        groups[name] = {
            "total": int(mask.sum()),
            "fraud": int(labels[mask].sum()),
            "legitimate": int(mask.sum() - labels[mask].sum()),
        }
    block = decisions == "BLOCK"
    alert = decisions != "APPROVE"
    return {
        "model_version": service.model_version,
        "review_threshold": service.review_threshold,
        "block_threshold": service.block_threshold,
        "pr_auc": float(average_precision_score(labels, scores)),
        "decisions": groups,
        "block_precision": float(precision_score(labels, block)),
        "block_recall": float(recall_score(labels, block)),
        "block_f1": float(f1_score(labels, block)),
        "alert_precision": float(precision_score(labels, alert)),
        "alert_recall": float(recall_score(labels, alert)),
        "alert_f1": float(f1_score(labels, alert)),
    }


def evaluate(
    baseline_path: Path,
    candidate_path: Path,
    test_path: Path,
    labels_path: Path,
) -> dict:
    baseline = ScoringService(baseline_path)
    candidate = ScoringService(candidate_path)
    if baseline.model.feature_columns != candidate.model.feature_columns:
        raise ValueError("model feature schemas differ")
    features, labels, split = _load_test_for_final_evaluation(
        test_path, labels_path, candidate.model.feature_columns
    )
    return {
        "created_at_utc": datetime.now(UTC).isoformat(),
        "split": split,
        "test_used_for_model_or_policy_selection": False,
        "note": "The v1 test result was already known before the v2 experiment.",
        "baseline": _metrics(baseline, features, labels),
        "candidate": _metrics(candidate, features, labels),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=Path("data/artifacts/m2/xgboost.joblib"))
    parser.add_argument(
        "--candidate", type=Path, default=Path("data/artifacts/m2/xgboost_v2.joblib")
    )
    parser.add_argument("--test", type=Path, default=Path("data/prepared/ieee-cis/test.parquet"))
    parser.add_argument(
        "--test-labels", type=Path, default=Path("data/prepared/ieee-cis/test_labels.parquet")
    )
    parser.add_argument("--output", type=Path, default=Path("data/artifacts/m2/v2_evaluation.json"))
    args = parser.parse_args()
    report = evaluate(args.baseline, args.candidate, args.test, args.test_labels)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
