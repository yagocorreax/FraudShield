import json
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


class BatchModel:
    name = "batch-v1"
    feature_schema_hash = "test-hash"

    def __init__(self):
        self.calls = 0

    def predict_proba(self, frame):
        self.calls += 1
        return [0.1] * len(frame)


class VersionedBatchModel(BatchModel):
    name = "xgboost-v2-test"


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


def test_scoring_service_uses_one_model_call_for_batch(tmp_path: Path) -> None:
    import joblib

    artifact = tmp_path / "batch.joblib"
    joblib.dump(BatchModel(), artifact)
    service = ScoringService(artifact)
    events = [
        TransactionEvent(
            transaction_id=f"t{i}",
            source_transaction_dt=i,
            replay_sent_at=datetime.now(UTC),
            correlation_id=f"c{i}",
            run_id="r1",
            features={"TransactionAmt": float(i)},
        )
        for i in range(2)
    ]
    decisions = service.score_many(events)
    assert [item.transaction_id for item in decisions] == ["t0", "t1"]
    assert service.model.calls == 1


def test_scoring_service_loads_versioned_decision_policy(tmp_path: Path) -> None:
    import joblib

    artifact = tmp_path / "batch.joblib"
    joblib.dump(BatchModel(), artifact)
    artifact.with_suffix(".policy.json").write_text(
        json.dumps(
            {
                "model_version": "batch-v1",
                "feature_schema_hash": "test-hash",
                "review_threshold": 0.05,
                "block_threshold": 0.09,
            }
        ),
        encoding="utf-8",
    )
    service = ScoringService(artifact)
    event = TransactionEvent(
        transaction_id="t0",
        source_transaction_dt=0,
        replay_sent_at=datetime.now(UTC),
        correlation_id="c0",
        run_id="r0",
        features={"TransactionAmt": 1.0},
    )
    assert service.score(event).decision is Decision.BLOCK

    artifact.with_suffix(".policy.json").write_text(
        json.dumps(
            {
                "model_version": "wrong-version",
                "feature_schema_hash": "test-hash",
                "review_threshold": 0.05,
                "block_threshold": 0.09,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="model_version"):
        ScoringService(artifact)


def test_versioned_model_requires_its_policy(tmp_path: Path) -> None:
    import joblib

    artifact = tmp_path / "versioned.joblib"
    joblib.dump(VersionedBatchModel(), artifact)
    with pytest.raises(FileNotFoundError, match="decision policy"):
        ScoringService(artifact)
