"""Train and evaluate the FraudShield M2 models.

Training and model selection use only ``train.parquet`` and
``validation.parquet``. The held-out test labels are read once, after the
selected model and validation threshold have been locked, for final reporting.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import joblib
import numpy as np
import pandas as pd
import sklearn
import xgboost as xgb
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import SGDClassifier
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

LABEL_COLUMN = "isFraud"
IDENTIFIER_COLUMNS = frozenset({"TransactionID", "transaction_id"})
REPLAY_METADATA_COLUMNS = frozenset(
    {"schema_version", "source_transaction_dt", "run_id", "correlation_id"}
)
EXCLUDED_COLUMNS = (
    frozenset({LABEL_COLUMN, "TransactionDT"})
    | IDENTIFIER_COLUMNS
    | REPLAY_METADATA_COLUMNS
)
EXPECTED_FEATURE_COUNT = 431
TRAINING_SCHEMA_VERSION = 2


def _read_parquet(path: Path) -> pd.DataFrame:
    if not path.is_file():
        raise FileNotFoundError(f"Parquet input does not exist: {path}")
    connection = duckdb.connect()
    try:
        return connection.execute(
            "SELECT * FROM read_parquet(?)", [str(path.resolve())]
        ).df()
    finally:
        connection.close()


def prepare_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Apply the persisted M2 feature exclusion contract to a raw frame."""

    forbidden_aliases = {name for name in frame.columns if name.casefold() == "is_fraud"}
    if forbidden_aliases:
        raise ValueError("input contains forbidden label alias: is_fraud")
    excluded = [name for name in frame.columns if name in EXCLUDED_COLUMNS]
    features = frame.drop(columns=excluded).copy()
    if features.empty:
        raise ValueError("no model features remain after removing metadata")
    return features


def _labels(frame: pd.DataFrame, source: Path) -> np.ndarray:
    if LABEL_COLUMN not in frame.columns:
        raise ValueError(f"{source} is missing required label column: {LABEL_COLUMN}")
    labels = frame[LABEL_COLUMN].to_numpy(dtype=np.int8, na_value=-1)
    if np.any(~np.isin(labels, [0, 1])):
        raise ValueError(f"{source} contains labels outside {{0, 1}}")
    return labels


def _split_metadata(frame: pd.DataFrame, labels: np.ndarray) -> dict[str, Any]:
    transaction_dt = frame.get("TransactionDT")
    return {
        "rows": len(frame),
        "fraud_rows": int(labels.sum()),
        "fraud_rate": float(labels.mean()),
        "transaction_dt_min": int(transaction_dt.min()) if transaction_dt is not None else None,
        "transaction_dt_max": int(transaction_dt.max()) if transaction_dt is not None else None,
    }


def _load_labeled_split(path: Path) -> tuple[pd.DataFrame, np.ndarray, dict[str, Any]]:
    frame = _read_parquet(path)
    labels = _labels(frame, path)
    return prepare_features(frame), labels, _split_metadata(frame, labels)


def _validate_feature_schema(train: pd.DataFrame, other: pd.DataFrame, name: str) -> None:
    train_columns = list(train.columns)
    other_columns = list(other.columns)
    if train_columns != other_columns:
        missing = sorted(set(train_columns) - set(other_columns))
        extra = sorted(set(other_columns) - set(train_columns))
        raise ValueError(
            f"train/{name} feature schemas differ: "
            f"missing_in_{name}={missing}, extra_in_{name}={extra}"
        )


def feature_schema_hash(columns: tuple[str, ...] | list[str]) -> str:
    canonical = json.dumps(list(columns), ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_preprocessor(frame: pd.DataFrame) -> ColumnTransformer:
    """Create preprocessing from train columns; validation/test never fit it."""

    numeric_columns = list(frame.select_dtypes(include=["number", "bool"]).columns)
    categorical_columns = [name for name in frame.columns if name not in numeric_columns]
    numeric_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
            ("scaler", StandardScaler(with_mean=False)),
        ]
    )
    categorical_pipeline = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            (
                "one_hot",
                OneHotEncoder(
                    handle_unknown="ignore",
                    min_frequency=2,
                    sparse_output=True,
                    dtype=np.float32,
                ),
            ),
        ]
    )
    transformers: list[tuple[str, Pipeline, list[str]]] = []
    if numeric_columns:
        transformers.append(("numeric", numeric_pipeline, numeric_columns))
    if categorical_columns:
        transformers.append(("categorical", categorical_pipeline, categorical_columns))
    return ColumnTransformer(
        transformers=transformers,
        remainder="drop",
        sparse_threshold=1.0,
        verbose_feature_names_out=False,
    )


@dataclass
class FraudModel:
    """Persisted estimator and its exact train-fitted preprocessing."""

    name: str
    feature_columns: tuple[str, ...]
    feature_schema_hash: str
    preprocessor: ColumnTransformer
    estimator: Any
    training_schema_version: int = TRAINING_SCHEMA_VERSION

    def predict_proba(self, frame: pd.DataFrame) -> np.ndarray:
        features = prepare_features(frame)
        if list(features.columns) != list(self.feature_columns):
            raise ValueError("inference feature order/schema does not match persisted model")
        transformed = self.preprocessor.transform(features.loc[:, self.feature_columns])
        return self.estimator.predict_proba(transformed)[:, 1]


# Keep bundles produced by ``python -m fraudshield_train`` loadable from a
# normal import in a later inference process.
if __name__ == "__main__":
    sys.modules.setdefault("fraudshield_train", sys.modules[__name__])
FraudModel.__module__ = "fraudshield_train"


def _select_f1_threshold(labels: np.ndarray, scores: np.ndarray) -> float:
    precision, recall, thresholds = precision_recall_curve(labels, scores)
    if thresholds.size == 0:
        return 0.5
    f1_values = (2 * precision[:-1] * recall[:-1]) / np.maximum(
        precision[:-1] + recall[:-1], np.finfo(float).eps
    )
    return float(np.clip(thresholds[int(np.nanargmax(f1_values))], 0.0, 1.0))


def _metrics_at_threshold(
    labels: np.ndarray, scores: np.ndarray, threshold: float
) -> dict[str, Any]:
    predictions = (scores >= threshold).astype(np.int8)
    tn, fp, fn, tp = confusion_matrix(labels, predictions, labels=[0, 1]).ravel()
    return {
        "threshold": float(threshold),
        "precision": float(precision_score(labels, predictions, zero_division=0)),
        "recall": float(recall_score(labels, predictions, zero_division=0)),
        "f1": float(f1_score(labels, predictions, zero_division=0)),
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "positive_predictions": int(predictions.sum()),
    }


def evaluate_validation(labels: np.ndarray, scores: np.ndarray) -> dict[str, Any]:
    """Calculate validation metrics and validation-only threshold tradeoffs."""

    threshold = _select_f1_threshold(labels, scores)
    tradeoff_thresholds = sorted({0.1, 0.25, 0.5, round(threshold, 8)})
    return {
        "pr_auc": float(average_precision_score(labels, scores)),
        "average_precision_method": "sklearn.average_precision_score",
        "threshold_selection": "maximum_validation_f1",
        "selected": _metrics_at_threshold(labels, scores, threshold),
        "threshold_tradeoffs": [
            _metrics_at_threshold(labels, scores, value) for value in tradeoff_thresholds
        ],
        "validation_rows": int(labels.size),
        "validation_fraud_rows": int(labels.sum()),
    }


def _fit_models(
    train_features: pd.DataFrame,
    train_labels: np.ndarray,
    validation_features: pd.DataFrame,
    validation_labels: np.ndarray,
    *,
    threads: int,
    random_state: int,
    xgb_estimators: int,
    xgb_early_stopping_rounds: int,
) -> tuple[dict[str, FraudModel], dict[str, dict[str, Any]], dict[str, Any]]:
    feature_columns = tuple(train_features.columns)
    if len(feature_columns) != EXPECTED_FEATURE_COUNT:
        raise ValueError(
            f"expected the IEEE-CIS schema.features allowlist to contain "
            f"{EXPECTED_FEATURE_COUNT} columns, found {len(feature_columns)}"
        )
    preprocessor = build_preprocessor(train_features)
    transformed_train = preprocessor.fit_transform(train_features)
    transformed_validation = preprocessor.transform(validation_features)

    train_positive = int(train_labels.sum())
    train_negative = int(train_labels.size - train_positive)
    if train_positive == 0 or train_negative == 0:
        raise ValueError("training labels must contain both classes")
    xgb_model = xgb.XGBClassifier(
        objective="binary:logistic",
        eval_metric="aucpr",
        n_estimators=xgb_estimators,
        max_depth=6,
        learning_rate=0.05,
        min_child_weight=2,
        subsample=0.8,
        colsample_bytree=0.8,
        reg_lambda=1.0,
        scale_pos_weight=train_negative / train_positive,
        tree_method="hist",
        n_jobs=threads,
        random_state=random_state,
        early_stopping_rounds=xgb_early_stopping_rounds,
    )
    classifiers: dict[str, Any] = {
        "baseline": SGDClassifier(
            loss="log_loss",
            class_weight="balanced",
            alpha=1e-5,
            max_iter=100,
            tol=None,
            random_state=random_state,
        ),
        "xgboost": xgb_model,
    }
    models: dict[str, FraudModel] = {}
    metrics: dict[str, dict[str, Any]] = {}
    schema_hash = feature_schema_hash(feature_columns)
    for name, estimator in classifiers.items():
        if name == "xgboost":
            estimator.fit(
                transformed_train,
                train_labels,
                eval_set=[(transformed_validation, validation_labels)],
                verbose=False,
            )
        else:
            estimator.fit(transformed_train, train_labels)
        scores = estimator.predict_proba(transformed_validation)[:, 1]
        models[name] = FraudModel(
            name=name,
            feature_columns=feature_columns,
            feature_schema_hash=schema_hash,
            preprocessor=preprocessor,
            estimator=estimator,
        )
        metrics[name] = evaluate_validation(validation_labels, scores)

    numeric_columns = list(train_features.select_dtypes(include=["number", "bool"]).columns)
    preprocessing = {
        "excluded_columns": sorted(EXCLUDED_COLUMNS),
        "feature_allowlist": list(feature_columns),
        "feature_count": len(feature_columns),
        "feature_schema_hash": schema_hash,
        "numeric_columns": numeric_columns,
        "categorical_columns": [
            name for name in feature_columns if name not in numeric_columns
        ],
        "transformed_feature_count": int(transformed_train.shape[1]),
        "fit_split": "train",
        "numeric_imputation": "median_plus_missing_indicators",
        "categorical_encoding": "one_hot_train_vocabulary_handle_unknown_ignore",
    }
    return models, metrics, preprocessing


def _load_test_for_final_evaluation(
    test_path: Path, labels_path: Path, expected_columns: tuple[str, ...]
) -> tuple[pd.DataFrame, np.ndarray, dict[str, Any]]:
    test_frame = _read_parquet(test_path)
    labels_frame = _read_parquet(labels_path)
    for frame, name in ((test_frame, "test"), (labels_frame, "test_labels")):
        if "TransactionID" not in frame.columns and "transaction_id" not in frame.columns:
            raise ValueError(f"{name} is missing a transaction identifier for the final 1:1 join")
    test_ids = (
        test_frame["TransactionID"]
        if "TransactionID" in test_frame
        else test_frame["transaction_id"]
    ).astype("string")
    label_ids = (
        labels_frame["TransactionID"]
        if "TransactionID" in labels_frame
        else labels_frame["transaction_id"]
    ).astype("string")
    if test_ids.duplicated().any() or label_ids.duplicated().any():
        raise ValueError("test or test_labels contains duplicate transaction identifiers")
    label_values = (
        labels_frame[LABEL_COLUMN]
        if LABEL_COLUMN in labels_frame
        else labels_frame["is_fraud"]
    )
    joined = pd.DataFrame({"TransactionID": test_ids}).merge(
        pd.DataFrame({"TransactionID": label_ids, LABEL_COLUMN: label_values}),
        on="TransactionID",
        how="inner",
        validate="one_to_one",
    )
    if len(joined) != len(test_frame) or len(joined) != len(labels_frame):
        raise ValueError("test/test_labels join is not a complete 1:1 match")
    labels = _labels(joined, labels_path)
    features = prepare_features(test_frame)
    if list(features.columns) != list(expected_columns):
        raise ValueError("test feature schema does not match the persisted train allowlist")
    return features, labels, _split_metadata(test_frame, labels)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8"
    )
    temporary.replace(path)


def train(
    train_path: Path,
    validation_path: Path,
    output_dir: Path,
    *,
    test_path: Path | None = None,
    test_labels_path: Path | None = None,
    threads: int = 2,
    random_state: int = 42,
    xgb_estimators: int = 300,
    xgb_early_stopping_rounds: int = 30,
) -> dict[str, Any]:
    """Train both models, lock the validation choice, and persist the report."""

    train_features, train_labels, train_meta = _load_labeled_split(train_path)
    validation_features, validation_labels, validation_meta = _load_labeled_split(validation_path)
    _validate_feature_schema(train_features, validation_features, "validation")
    models, metrics, preprocessing = _fit_models(
        train_features,
        train_labels,
        validation_features,
        validation_labels,
        threads=threads,
        random_state=random_state,
        xgb_estimators=xgb_estimators,
        xgb_early_stopping_rounds=xgb_early_stopping_rounds,
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    model_paths: dict[str, str] = {}
    for name, model in models.items():
        model_path = output_dir / f"{name}.joblib"
        temporary = model_path.with_suffix(model_path.suffix + ".tmp")
        joblib.dump(model, temporary, compress=3)
        temporary.replace(model_path)
        model_paths[name] = model_path.name

    selected_model = max(metrics, key=lambda name: metrics[name]["pr_auc"])
    selected_threshold = metrics[selected_model]["selected"]["threshold"]
    test_report: dict[str, Any] = {"evaluated": False}
    if (test_path is None) != (test_labels_path is None):
        raise ValueError("test_path and test_labels_path must be provided together")
    if test_path is not None and test_labels_path is not None:
        test_features, test_labels, test_meta = _load_test_for_final_evaluation(
            test_path, test_labels_path, tuple(preprocessing["feature_allowlist"])
        )
        test_scores = models[selected_model].predict_proba(test_features)
        test_report = {
            "evaluated": True,
            "locked_model": selected_model,
            "locked_threshold": selected_threshold,
            "split": test_meta,
            "pr_auc": float(average_precision_score(test_labels, test_scores)),
            "metrics_at_locked_validation_threshold": _metrics_at_threshold(
                test_labels, test_scores, selected_threshold
            ),
        }

    report = {
        "schema_version": TRAINING_SCHEMA_VERSION,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "data": {
            "splits": {"train": train_meta, "validation": validation_meta},
            "train_path": str(train_path.resolve()),
            "validation_path": str(validation_path.resolve()),
            "test_labels_used_for_fitting_or_tuning": False,
            "prevalence_baseline_pr_auc": float(validation_labels.mean()),
        },
        "preprocessing": preprocessing,
        "models": metrics,
        "selection": {
            "locked_model": selected_model,
            "selection_metric": "validation_pr_auc",
            "locked_threshold": selected_threshold,
            "business_threshold_acceptance": "not_supplied",
        },
        "test_final_evaluation": test_report,
        "artifacts": model_paths,
        "runtime": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "scikit_learn": sklearn.__version__,
            "xgboost": xgb.__version__,
        },
        "training": {
            "random_state": random_state,
            "threads": threads,
            "xgb_estimators": xgb_estimators,
            "xgb_early_stopping_rounds": xgb_early_stopping_rounds,
            "validation_used_for": "xgb_early_stopping_model_selection_threshold_selection",
        },
    }
    _write_json(output_dir / "validation_metrics.json", report)
    return report


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", type=Path, required=True, help="labeled training parquet")
    parser.add_argument("--validation", type=Path, required=True, help="labeled validation parquet")
    parser.add_argument("--test", type=Path, help="held-out test parquet for final evaluation")
    parser.add_argument("--test-labels", type=Path, help="held-out test_labels parquet")
    parser.add_argument(
        "--output", type=Path, default=Path("data/artifacts/m2"), help="ignored artifact directory"
    )
    parser.add_argument("--threads", type=int, default=2, choices=range(1, 17))
    parser.add_argument("--random-state", type=int, default=42)
    parser.add_argument("--xgb-estimators", type=int, default=300, choices=range(1, 2001))
    parser.add_argument("--xgb-early-stopping-rounds", type=int, default=30, choices=range(1, 501))
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    report = train(
        args.train,
        args.validation,
        args.output,
        test_path=args.test,
        test_labels_path=args.test_labels,
        threads=args.threads,
        random_state=args.random_state,
        xgb_estimators=args.xgb_estimators,
        xgb_early_stopping_rounds=args.xgb_early_stopping_rounds,
    )
    for name, values in report["models"].items():
        selected = values["selected"]
        print(
            f"{name}: pr_auc={values['pr_auc']:.6f} "
            f"precision={selected['precision']:.6f} recall={selected['recall']:.6f} "
            f"f1={selected['f1']:.6f} threshold={selected['threshold']:.6f}"
        )
    print(f"Locked model: {report['selection']['locked_model']}")
    print(f"Artifacts written to {args.output.resolve()}")


if __name__ == "__main__":
    main()
