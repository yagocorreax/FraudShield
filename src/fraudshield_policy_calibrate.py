"""Compare TabFormer decision policies on validation without tuning on test."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score, precision_recall_curve


def _load_validation(model: Any, path: Path) -> tuple[np.ndarray, np.ndarray]:
    labels_parts: list[np.ndarray] = []
    scores_parts: list[np.ndarray] = []
    columns = [*model.feature_columns, "isFraud"]
    for batch in pq.ParquetFile(path).iter_batches(batch_size=100_000, columns=columns):
        frame = batch.to_pandas()
        labels_parts.append(frame.pop("isFraud").to_numpy(dtype=np.uint8))
        scores_parts.append(model.predict_proba(frame))
    return np.concatenate(labels_parts), np.concatenate(scores_parts)


def _summarize(
    labels: np.ndarray,
    scores: np.ndarray,
    review_threshold: float,
    block_threshold: float,
) -> dict[str, Any]:
    blocked = scores >= block_threshold
    alerted = scores >= review_threshold
    groups: dict[str, dict[str, int]] = {}
    for name, mask in (
        ("APPROVE", scores < review_threshold),
        ("REVIEW", (scores >= review_threshold) & ~blocked),
        ("BLOCK", blocked),
    ):
        total = int(mask.sum())
        fraud = int(labels[mask].sum())
        groups[name] = {"total": total, "fraud": fraud, "legitimate": total - fraud}

    alert_total = int(alerted.sum())
    alert_fraud = int(labels[alerted].sum())
    block_total = int(blocked.sum())
    block_fraud = int(labels[blocked].sum())
    alert_precision = alert_fraud / alert_total if alert_total else 0.0
    alert_recall = alert_fraud / int(labels.sum()) if labels.sum() else 0.0
    block_precision = block_fraud / block_total if block_total else 0.0
    block_recall = block_fraud / int(labels.sum()) if labels.sum() else 0.0
    return {
        "review_threshold": review_threshold,
        "block_threshold": block_threshold,
        "alert_rate": alert_total / len(labels),
        "alert_precision": alert_precision,
        "alert_recall": alert_recall,
        "alert_f1": (
            2 * alert_precision * alert_recall / (alert_precision + alert_recall)
            if alert_precision + alert_recall
            else 0.0
        ),
        "block_precision": block_precision,
        "block_recall": block_recall,
        "decisions": groups,
    }


def calibrate(
    model_path: Path,
    validation_path: Path,
    output_path: Path,
    *,
    review_budgets: tuple[float, ...] = (0.02, 0.05, 0.10, 0.15),
    block_precision_targets: tuple[float, ...] = (0.90, 0.95, 0.98),
    selected_review_budget: float | None = None,
    selected_block_precision_target: float = 0.95,
    policy_output_path: Path | None = None,
) -> dict[str, Any]:
    if any(
        not 0 < value < 1
        for value in (
            *review_budgets,
            *block_precision_targets,
            selected_block_precision_target,
            *((selected_review_budget,) if selected_review_budget is not None else ()),
        )
    ):
        raise ValueError("review budgets and precision targets must be between zero and one")
    model = joblib.load(model_path)
    labels, scores = _load_validation(model, validation_path)
    precision, recall, thresholds = precision_recall_curve(labels, scores)
    existing_policy_path = model_path.with_suffix(".policy.json")
    existing_policy = json.loads(existing_policy_path.read_text(encoding="utf-8"))
    current = _summarize(
        labels,
        scores,
        float(existing_policy["review_threshold"]),
        float(existing_policy["block_threshold"]),
    )

    budgets = list(review_budgets)
    if selected_review_budget is not None and selected_review_budget not in budgets:
        budgets.append(selected_review_budget)
    precision_targets = list(block_precision_targets)
    if selected_block_precision_target not in precision_targets:
        precision_targets.append(selected_block_precision_target)
    candidates: list[dict[str, Any]] = []
    for budget in budgets:
        review_threshold = float(np.quantile(scores, 1.0 - budget))
        for precision_target in precision_targets:
            eligible = np.flatnonzero(
                (thresholds > review_threshold) & (precision[:-1] >= precision_target)
            )
            if eligible.size == 0:
                candidates.append(
                    {
                        "review_budget": budget,
                        "block_precision_target": precision_target,
                        "feasible": False,
                    }
                )
                continue
            best = int(eligible[np.argmax(recall[:-1][eligible])])
            block_threshold = float(thresholds[best])
            summary = _summarize(labels, scores, review_threshold, block_threshold)
            candidates.append(
                {
                    "review_budget": budget,
                    "block_precision_target": precision_target,
                    "feasible": True,
                    **summary,
                }
            )

    eligible_candidates = [
        item
        for item in candidates
        if item.get("block_precision_target") == selected_block_precision_target
        and item.get("feasible")
        and (
            selected_review_budget is None
            or item.get("review_budget") == selected_review_budget
        )
    ]
    selected = (
        max(eligible_candidates, key=lambda item: item["alert_f1"])
        if eligible_candidates
        else None
    )
    if selected is None:
        raise ValueError("selected review budget and block precision target are infeasible")
    policy = {
        "model_version": model.name,
        "feature_schema_hash": model.feature_schema_hash,
        "review_threshold": selected["review_threshold"],
        "block_threshold": selected["block_threshold"],
        "policy_selection_split": "validation",
        "review_budget_fraction": selected["review_budget"],
        "review_selection": (
            "maximum_validation_alert_f1_across_budget_grid"
            if selected_review_budget is None
            else "specified_validation_alert_budget"
        ),
        "block_precision_target": selected_block_precision_target,
        "block_selection": "maximum_validation_recall_at_precision_target",
        "validation_metrics": {
            key: selected[key]
            for key in (
                "alert_rate",
                "alert_precision",
                "alert_recall",
                "alert_f1",
                "block_precision",
                "block_recall",
                "decisions",
            )
        },
    }

    report: dict[str, Any] = {
        "created_at_utc": datetime.now(UTC).isoformat(),
        "model_version": model.name,
        "feature_schema_hash": model.feature_schema_hash,
        "split": "validation",
        "rows": int(labels.size),
        "fraud_rows": int(labels.sum()),
        "fraud_rate": float(labels.mean()),
        "pr_auc": float(average_precision_score(labels, scores)),
        "test_used_for_policy_selection": False,
        "current_policy": current,
        "candidates": candidates,
        "selected_candidate": policy,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if policy_output_path is not None:
        policy_output_path.parent.mkdir(parents=True, exist_ok=True)
        policy_output_path.write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model", type=Path, default=Path("data/artifacts/m2/xgboost_tabformer_v1.joblib")
    )
    parser.add_argument(
        "--validation", type=Path, default=Path("data/prepared/tabformer/validation.parquet")
    )
    parser.add_argument(
        "--output", type=Path, default=Path("data/artifacts/m2/tabformer_policy_calibration.json")
    )
    parser.add_argument("--review-budget", type=float)
    parser.add_argument("--block-precision-target", type=float, default=0.95)
    parser.add_argument("--policy-output", type=Path)
    args = parser.parse_args()
    print(
        json.dumps(
            calibrate(
                args.model,
                args.validation,
                args.output,
                selected_review_budget=args.review_budget,
                selected_block_precision_target=args.block_precision_target,
                policy_output_path=args.policy_output,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
