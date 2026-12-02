from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from fraudshield_train import evaluate_validation, feature_schema_hash, prepare_features


def test_prepare_features_excludes_labels_identifiers_and_replay_metadata() -> None:
    frame = pd.DataFrame(
        {
            "TransactionID": [1],
            "isFraud": [0],
            "TransactionDT": [10],
            "schema_version": [1],
            "run_id": ["run-1"],
            "real_feature": [3.5],
        }
    )

    features = prepare_features(frame)

    assert list(features.columns) == ["real_feature"]


def test_prepare_features_rejects_label_alias() -> None:
    with pytest.raises(ValueError, match="forbidden label alias"):
        prepare_features(pd.DataFrame({"is_fraud": [0], "feature": [1]}))


def test_validation_metrics_include_threshold_tradeoffs_and_confusion_matrix() -> None:
    labels = np.array([0, 0, 1, 1], dtype=np.int8)
    scores = np.array([0.05, 0.2, 0.7, 0.9])

    metrics = evaluate_validation(labels, scores)

    assert metrics["pr_auc"] == pytest.approx(1.0)
    assert metrics["selected"]["confusion_matrix"] == {"tn": 2, "fp": 0, "fn": 0, "tp": 2}
    assert len(metrics["threshold_tradeoffs"]) == 4


def test_feature_schema_hash_is_order_sensitive() -> None:
    assert feature_schema_hash(["a", "b"]) != feature_schema_hash(["b", "a"])
