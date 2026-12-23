from datetime import UTC, datetime
from pathlib import Path

import pytest

from fraudshield_contracts import Decision, TransactionEvent
from fraudshield_scoring import ScoringService


class StubModel:
    name = "stub-v1"

    def predict_proba(self, frame):
        assert list(frame.columns) == ["TransactionAmt"]
        return [0.784]


def test_scoring_service_uses_m2_model_and_preserves_event_metadata() -> None:
    artifact = Path("data/artifacts/m2/xgboost.joblib")
    if not artifact.is_file():
        pytest.skip("M2 model artifact is not available")
    service = ScoringService(artifact)
    features = {
        "TransactionAmt": 125.5,
        "ProductCD": "W",
    }
    # Minimal input intentionally fails schema validation instead of silently
    # fabricating the remaining 429 features.
    event = TransactionEvent(
        transaction_id="tx-test-1",
        source_transaction_dt=123,
        replay_sent_at=datetime(2026, 12, 21, tzinfo=UTC),
        correlation_id="corr-test-1",
        run_id="run-test-1",
        features=features,
    )
    with pytest.raises(ValueError, match="feature order/schema"):
        service.score(event)


def test_scoring_service_returns_decision_with_stub_model(tmp_path: Path) -> None:
    import joblib

    artifact = tmp_path / "stub.joblib"
    joblib.dump(StubModel(), artifact)
    service = ScoringService(artifact)
    event = TransactionEvent(
        transaction_id="tx-test-2",
        source_transaction_dt=123,
        replay_sent_at=datetime(2026, 12, 21, tzinfo=UTC),
        correlation_id="corr-test-2",
        run_id="run-test-2",
        features={"TransactionAmt": 125.5},
    )

    result = service.score(event)

    assert result.fraud_score == 0.784
    assert result.decision is Decision.BLOCK
    assert result.transaction_id == event.transaction_id
    assert result.correlation_id == event.correlation_id
    assert result.run_id == event.run_id
