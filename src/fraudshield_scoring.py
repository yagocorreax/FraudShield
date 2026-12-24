"""Local inference service for transaction events using a persisted M2 model."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import joblib
import pandas as pd

from fraudshield_contracts import (
    BLOCK_THRESHOLD,
    REVIEW_THRESHOLD,
    Decision,
    FraudDecision,
    TransactionEvent,
)


class ScoringService:
    """Score validated events and create auditable decisions; no external actions."""

    def __init__(self, model_path: Path) -> None:
        if not model_path.is_file():
            raise FileNotFoundError(f"model artifact not found: {model_path}")
        self.model = joblib.load(model_path)
        if not callable(getattr(self.model, "predict_proba", None)):
            raise TypeError("model artifact must expose predict_proba")
        self.model_version = str(getattr(self.model, "name", model_path.stem))
        self.review_threshold = REVIEW_THRESHOLD
        self.block_threshold = BLOCK_THRESHOLD
        policy_path = model_path.with_suffix(".policy.json")
        if self.model_version.startswith("xgboost-v") and not policy_path.is_file():
            raise FileNotFoundError(f"decision policy not found: {policy_path}")
        if policy_path.is_file():
            policy = json.loads(policy_path.read_text(encoding="utf-8"))
            if policy.get("model_version") != self.model_version:
                raise ValueError("decision policy model_version does not match the model")
            if policy.get("feature_schema_hash") != getattr(
                self.model, "feature_schema_hash", None
            ):
                raise ValueError("decision policy feature schema does not match the model")
            review = float(policy["review_threshold"])
            block = float(policy["block_threshold"])
            if not (math.isfinite(review) and math.isfinite(block) and 0 <= review < block <= 1):
                raise ValueError("decision policy thresholds must satisfy 0 <= review < block <= 1")
            self.review_threshold = review
            self.block_threshold = block

    def classify(self, score: float) -> Decision:
        if score >= self.block_threshold:
            return Decision.BLOCK
        if score >= self.review_threshold:
            return Decision.REVIEW
        return Decision.APPROVE

    def score(self, event: TransactionEvent) -> FraudDecision:
        """Apply the M2 feature contract and approved score bands to one event."""
        return self.score_many([event])[0]

    def score_many(self, events: Sequence[TransactionEvent]) -> list[FraudDecision]:
        """Apply the persisted preprocessing and model to a full Kafka batch."""
        if not events:
            return []
        frame = pd.DataFrame([event.features for event in events])
        scores = self.model.predict_proba(frame)
        if len(scores) != len(events):
            raise ValueError("model must return exactly one score per event")
        processed_at = datetime.now(UTC)
        return [
            FraudDecision(
                transaction_id=event.transaction_id,
                correlation_id=event.correlation_id,
                run_id=event.run_id,
                model_version=self.model_version,
                fraud_score=float(score),
                decision=self.classify(float(score)),
                processed_at=processed_at,
            )
            for event, score in zip(events, scores, strict=True)
        ]
