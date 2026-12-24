"""Compare a small, fixed XGBoost search on the temporal validation split."""

from __future__ import annotations

import argparse
import json
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path

import joblib
import numpy as np
import xgboost as xgb
from sklearn.metrics import average_precision_score

from fraudshield_train import (
    FraudModel,
    _load_labeled_split,
    _validate_feature_schema,
    build_preprocessor,
    evaluate_validation,
    feature_schema_hash,
)


def compare(train_path: Path, validation_path: Path, output_dir: Path) -> dict:
    train_features, train_labels, train_meta = _load_labeled_split(train_path)
    validation_features, validation_labels, validation_meta = _load_labeled_split(
        validation_path
    )
    _validate_feature_schema(train_features, validation_features, "validation")
    columns = tuple(train_features.columns)
    preprocessor = build_preprocessor(train_features)
    train_matrix = preprocessor.fit_transform(train_features)
    validation_matrix = preprocessor.transform(validation_features)
    ratio = float((len(train_labels) - train_labels.sum()) / train_labels.sum())

    candidates = {
        "unweighted_depth6": {
            "max_depth": 6,
            "min_child_weight": 2,
            "reg_lambda": 1.0,
            "scale_pos_weight": 1.0,
            "learning_rate": 0.05,
        },
        "moderate_weight_depth5": {
            "max_depth": 5,
            "min_child_weight": 5,
            "reg_lambda": 5.0,
            "scale_pos_weight": float(np.sqrt(ratio)),
            "learning_rate": 0.05,
        },
        "regularized_depth4": {
            "max_depth": 4,
            "min_child_weight": 5,
            "reg_lambda": 5.0,
            "scale_pos_weight": 1.0,
            "learning_rate": 0.05,
        },
        "weighted_depth8": {
            "max_depth": 8,
            "min_child_weight": 5,
            "reg_lambda": 5.0,
            "scale_pos_weight": ratio,
            "learning_rate": 0.03,
        },
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    results: dict[str, dict] = {}
    best_name = ""
    best_ap = -1.0
    for name, settings in candidates.items():
        started = time.perf_counter()
        estimator = xgb.XGBClassifier(
            objective="binary:logistic",
            eval_metric="aucpr",
            n_estimators=700,
            subsample=0.8,
            colsample_bytree=0.8,
            tree_method="hist",
            n_jobs=2,
            random_state=42,
            early_stopping_rounds=40,
            **settings,
        )
        estimator.fit(
            train_matrix,
            train_labels,
            eval_set=[(validation_matrix, validation_labels)],
            verbose=False,
        )
        scores = estimator.predict_proba(validation_matrix)[:, 1]
        metrics = evaluate_validation(validation_labels, scores)
        results[name] = {
            "settings": settings,
            "best_iteration": estimator.best_iteration,
            "duration_seconds": time.perf_counter() - started,
            "pr_auc": metrics["pr_auc"],
            "selected": metrics["selected"],
        }
        print(
            f"{name}: pr_auc={metrics['pr_auc']:.6f} "
            f"f1={metrics['selected']['f1']:.6f} "
            f"best_iteration={estimator.best_iteration}",
            flush=True,
        )
        if metrics["pr_auc"] > best_ap:
            best_ap = metrics["pr_auc"]
            best_name = name
            bundle = FraudModel(
                name=f"xgboost-v2-{name}",
                feature_columns=columns,
                feature_schema_hash=feature_schema_hash(columns),
                preprocessor=preprocessor,
                estimator=estimator,
            )
            temporary = output_dir / "candidate-best.joblib.tmp"
            joblib.dump(bundle, temporary, compress=3)
            temporary.replace(output_dir / "candidate-best.joblib")

    report = {
        "created_at_utc": datetime.now(UTC).isoformat(),
        "train": train_meta,
        "validation": validation_meta,
        "feature_count": len(columns),
        "transformed_feature_count": train_matrix.shape[1],
        "test_labels_used": False,
        "best_candidate": best_name,
        "candidates": results,
    }
    (output_dir / "comparison.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    return report


def promote(validation_path: Path, experiment_dir: Path, release_dir: Path) -> dict:
    """Release the validation-selected candidate and its matching decision policy."""
    comparison = json.loads((experiment_dir / "comparison.json").read_text(encoding="utf-8"))
    best = comparison["best_candidate"]
    model = joblib.load(experiment_dir / "candidate-best.joblib")
    if model.name != f"xgboost-v2-{best}":
        raise ValueError("candidate model does not match comparison report")
    features, labels, _ = _load_labeled_split(validation_path)
    scores = model.predict_proba(features)
    measured_ap = float(average_precision_score(labels, scores))
    expected_ap = comparison["candidates"][best]["pr_auc"]
    if not np.isclose(measured_ap, expected_ap, atol=1e-10):
        raise ValueError("candidate scores do not match comparison report")
    review_threshold = float(np.quantile(scores, 0.90))
    block_threshold = float(comparison["candidates"][best]["selected"]["threshold"])
    if not 0 <= review_threshold < block_threshold <= 1:
        raise ValueError("validation did not produce valid decision thresholds")
    release_dir.mkdir(parents=True, exist_ok=True)
    model_path = release_dir / "xgboost_v2.joblib"
    temporary_model = model_path.with_suffix(".joblib.tmp")
    shutil.copyfile(experiment_dir / "candidate-best.joblib", temporary_model)
    temporary_model.replace(model_path)
    policy = {
        "model_version": model.name,
        "feature_schema_hash": model.feature_schema_hash,
        "review_threshold": review_threshold,
        "block_threshold": block_threshold,
        "review_selection": "top_10_percent_validation_scores",
        "block_selection": "maximum_validation_f1",
        "validation_pr_auc": measured_ap,
        "test_labels_used_for_selection": False,
    }
    policy_path = model_path.with_suffix(".policy.json")
    temporary_policy = policy_path.with_suffix(".json.tmp")
    temporary_policy.write_text(json.dumps(policy, indent=2) + "\n", encoding="utf-8")
    temporary_policy.replace(policy_path)
    return policy


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", type=Path, default=Path("data/prepared/ieee-cis/train.parquet"))
    parser.add_argument(
        "--validation", type=Path, default=Path("data/prepared/ieee-cis/validation.parquet")
    )
    parser.add_argument("--output", type=Path, default=Path("data/artifacts/m2/experiments"))
    parser.add_argument("--promote", action="store_true", help="release the selected candidate")
    parser.add_argument("--release-dir", type=Path, default=Path("data/artifacts/m2"))
    args = parser.parse_args()
    if args.promote:
        print(json.dumps(promote(args.validation, args.output, args.release_dir), indent=2))
    else:
        compare(args.train, args.validation, args.output)


if __name__ == "__main__":
    main()
