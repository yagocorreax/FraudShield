"""Local inference service for transaction events using a persisted M2 model."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import joblib
import pandas as pd

from fraudshield_contracts import FraudDecision, TransactionEvent, classify_score


class ScoringService:
    """Score validated events and create auditable decisions; no external actions."""

    def __init__(self, model_path: Path) -> None:
        if not model_path.is_file():
            raise FileNotFoundError(f"model artifact not found: {model_path}")
        self.model = joblib.load(model_path)
        if not callable(getattr(self.model, "predict_proba", None)):
            raise TypeError("model artifact must expose predict_proba")
        self.model_version = str(getattr(self.model, "name", model_path.stem))

    def score(self, event: TransactionEvent) -> FraudDecision:
        """Apply the M2 feature contract and approved score bands to one event."""
        frame = pd.DataFrame([event.features])
        scores = self.model.predict_proba(frame)
        if len(scores) != 1:
            raise ValueError("model must return exactly one score per event")
        score = float(scores[0])
        return FraudDecision(
            transaction_id=event.transaction_id,
            correlation_id=event.correlation_id,
            run_id=event.run_id,
            model_version=self.model_version,
            fraud_score=score,
            decision=classify_score(score),
            processed_at=datetime.now(UTC),
        )
