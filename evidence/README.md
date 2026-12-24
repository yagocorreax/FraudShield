# Evidence index

The reports in this directory are compact, versioned summaries. Raw CSVs,
prepared Parquet, models, replay outputs, and the SQLite/Parquet decision sink
are local state under `data/` and are intentionally not committed.

## Model work

- `m2-v2/comparison.json`: IEEE-CIS validation comparison for the v1/v2 work.
- `m2-v2/test_evaluation.json` and `m2-v2/full_holdout_evaluation.json`:
  historical temporal test results.
- `m2-v2/policy.json` and `m2-v2/streaming.json`: previous policy and replay
  evidence for that model version.
- `tabformer/preparation.json`: source row count, split sizes, fraud rates, and
  date ranges for the TabFormer v3 work.
- `tabformer/test_evaluation.json`: v3 temporal test result under the policy
  used before M7.
- `tabformer/policy-m7-validation-calibration.json`: validation-only sweep of
  2%, 5%, 10%, and 15% alert budgets and BLOCK precision targets.
- `tabformer/policy-m7-selected-policy.json`: selected M7 thresholds and
  validation metrics.
- `tabformer/policy-m7-test-evaluation.json`: one locked temporal test
  evaluation of the selected M7 candidate. It was not used to retune it.
- `tabformer/policy-m7-previous-policy.json`: M7 starting thresholds.

## Streaming and performance

- `m5/results-2026-12-24.json` and `m5/unique-440540-2026-12-24.json`:
  earlier IEEE-CIS load and distinct-record summaries.
- `tabformer/producer-100k.json`, `producer-1m.json`, and
  `producer-full-replay.json` record producer delivery; matching `benchmark-*`
  files record persisted counts and pipeline latency.
- `tabformer/producer-m6-full-paced-8k.json` and
  `benchmark-m6-full-paced-8k.json` record the full 14,386,900-row M6 replay.
- Other `tabformer/*m6*100k.json` files compare the M6 burst and paced samples.
  The 6,000/s calibration ran after the local decision index had grown to about
  30 million IDs; do not compare it as if it used the same index size as the
  earlier 8,000/s full run.
- `tabformer/streaming-full-replay.json` records decision counts and policy
  outcomes from the earlier full replay.

## Logs and observability

The log pipeline implementation is in `src/fraudshield_log_pipeline.py` and
has deterministic unit coverage in `tests/unit/test_log_pipeline.py`.
`m4/live-smoke.json` records direct ingestion/normalization, orphan
reconciliation, and idempotent reconciliation against local SeaweedFS and
ElasticMQ. The earlier M5 summary records a passing test-suite run and the
Prometheus/Grafana configuration snapshot for that run; it is historical and
does not certify every later code change.

`m8/final-health.json` records the current Compose service state, Prometheus
target, Grafana dashboard provisioning, active policy limits, and the M4 smoke.

Prometheus and Grafana configuration is in `config/prometheus.yml` and
`config/grafana/`. The current Grafana dashboard JSON contains ten panels.

## Reading results

All model policy thresholds were selected on validation. The M7 holdout result
shows temporal drift: BLOCK precision was below its validation target. M6
throughput and latency depend on the local index size and host state. Read the
corresponding JSON metadata for run IDs, row counts, split, and latency
definition before comparing measurements.
