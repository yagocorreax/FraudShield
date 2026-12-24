"""Train a native-categorical XGBoost model on the prepared TabFormer splits."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import joblib
import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import average_precision_score, precision_recall_curve


@dataclass
class TabFormerFraudModel:
    name: str
    feature_columns: tuple[str, ...]
    categorical_columns: tuple[str, ...]
    category_values: dict[str, tuple[Any, ...]]
    feature_schema_hash: str
    estimator: Any

    def predict_proba(self, frame: pd.DataFrame) -> np.ndarray:
        if tuple(frame.columns) != self.feature_columns:
            raise ValueError("TabFormer feature order/schema does not match persisted model")
        features = frame.copy()
        for column in self.categorical_columns:
            codes = {value: index for index, value in enumerate(self.category_values[column])}
            features[column] = features[column].map(codes).fillna(-1).astype(np.int32)
        return self.estimator.predict_proba(features)[:, 1]


if __name__ == "__main__":
    sys.modules.setdefault("fraudshield_tabformer_train", sys.modules[__name__])
TabFormerFraudModel.__module__ = "fraudshield_tabformer_train"


def _read_split(path: Path) -> tuple[pd.DataFrame, np.ndarray]:
    connection = duckdb.connect()
    try:
        frame = connection.execute("SELECT * FROM read_parquet(?)", [str(path.resolve())]).df()
    finally:
        connection.close()
    labels = frame.pop("isFraud").to_numpy(dtype=np.uint8)
    frame = frame.drop(columns=["transaction_id", "source_transaction_dt"])
    return frame, labels


def _f1_threshold(labels: np.ndarray, scores: np.ndarray) -> float:
    precision, recall, thresholds = precision_recall_curve(labels, scores)
    f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(
        precision[:-1] + recall[:-1], np.finfo(np.float64).eps
    )
    return float(thresholds[int(np.argmax(f1))])


def train(
    prepared: Path,
    output: Path,
    *,
    threads: int = 4,
    estimators: int = 500,
    early_stopping_rounds: int = 40,
) -> dict[str, Any]:
    train_features, train_labels = _read_split(prepared / "train.parquet")
    validation_features, validation_labels = _read_split(prepared / "validation.parquet")
    if tuple(train_features.columns) != tuple(validation_features.columns):
        raise ValueError("train and validation schemas differ")
    if not train_labels.any() or train_labels.all():
        raise ValueError("training labels must contain both classes")

    categorical_names = {
        "user_id",
        "card_id",
        "use_chip",
        "merchant_name",
        "merchant_city",
        "merchant_state",
        "mcc",
        "errors",
    }
    categorical_columns = tuple(
        column
        for column in train_features.columns
        if column in categorical_names
        or not pd.api.types.is_numeric_dtype(train_features[column].dtype)
    )
    category_values: dict[str, tuple[Any, ...]] = {}
    for column in categorical_columns:
        values = tuple(pd.unique(train_features[column].dropna()))
        category_values[column] = values
        codes = {value: index for index, value in enumerate(values)}
        train_features[column] = train_features[column].map(codes).fillna(-1).astype(np.int32)
        validation_features[column] = (
            validation_features[column].map(codes).fillna(-1).astype(np.int32)
        )

    schema_text = json.dumps(list(train_features.columns), separators=(",", ":"))
    schema_hash = hashlib.sha256(schema_text.encode("utf-8")).hexdigest()
    estimator = xgb.XGBClassifier(
        objective="binary:logistic",
        eval_metric="aucpr",
        tree_method="hist",
        n_estimators=estimators,
        max_depth=8,
        learning_rate=0.05,
        min_child_weight=8,
        subsample=0.8,
        colsample_bytree=0.9,
        reg_lambda=2.0,
        scale_pos_weight=float((len(train_labels) - train_labels.sum()) / train_labels.sum()),
        n_jobs=threads,
        random_state=42,
        early_stopping_rounds=early_stopping_rounds,
    )
    started = datetime.now(UTC)
    estimator.fit(
        train_features,
        train_labels,
        eval_set=[(validation_features, validation_labels)],
        verbose=False,
    )
    scores = estimator.predict_proba(validation_features)[:, 1]
    block_threshold = _f1_threshold(validation_labels, scores)
    review_threshold = float(np.quantile(scores, 0.90))
    if review_threshold >= block_threshold:
        review_threshold = float(np.nextafter(block_threshold, 0.0))

    model = TabFormerFraudModel(
        name="xgboost-v3-tabformer",
        feature_columns=tuple(train_features.columns),
        categorical_columns=categorical_columns,
        category_values=category_values,
        feature_schema_hash=schema_hash,
        estimator=estimator,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, output, compress=3)
    policy = {
        "model_version": model.name,
        "feature_schema_hash": schema_hash,
        "review_threshold": review_threshold,
        "block_threshold": block_threshold,
        "policy_selection_split": "validation",
    }
    output.with_suffix(".policy.json").write_text(
        json.dumps(policy, indent=2) + "\n", encoding="utf-8"
    )
    return {
        "model_version": model.name,
        "created_at_utc": started.isoformat(),
        "train_rows": len(train_labels),
        "train_fraud_rows": int(train_labels.sum()),
        "validation_rows": len(validation_labels),
        "validation_fraud_rows": int(validation_labels.sum()),
        "validation_pr_auc": float(average_precision_score(validation_labels, scores)),
        "review_threshold": review_threshold,
        "block_threshold": block_threshold,
        "best_iteration": int(estimator.best_iteration),
        "feature_count": len(model.feature_columns),
        "categorical_feature_count": len(categorical_columns),
        "feature_schema_hash": schema_hash,
        "model_path": str(output),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=Path("data/prepared/tabformer"))
    parser.add_argument(
        "--output", type=Path, default=Path("data/artifacts/m2/xgboost_tabformer_v1.joblib")
    )
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--estimators", type=int, default=500)
    parser.add_argument("--early-stopping-rounds", type=int, default=40)
    args = parser.parse_args()
    print(
        json.dumps(
            train(
                args.prepared,
                args.output,
                threads=args.threads,
                estimators=args.estimators,
                early_stopping_rounds=args.early_stopping_rounds,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
