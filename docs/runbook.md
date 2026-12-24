# FraudShield local runbook

This runbook is the current operational reference for the completed M1-M8 local
project. The walkthroughs elsewhere in `README.md` include historical M5/v1/v2
measurements; use this file for the active TabFormer v3 setup.

## Scope and topology

FraudShield is a local proof of concept. The measured topology is one Kafka
broker and one scoring worker in Docker Desktop. It is not a highly available
or production deployment. The current model is `xgboost-v3-tabformer`; its
historical artifact filename is `xgboost_tabformer_v1.joblib`.

The scoring path is:

```text
TabFormer Parquet -> Kafka transactions.raw -> scoring worker
                  -> Kafka fraud.decisions -> Parquet plus SQLite index
```

Prometheus scrapes the worker. Grafana provisions the `FraudShield Streaming`
dashboard from `config/grafana/dashboards.json`. The separate log path uses
Fluent Bit, SeaweedFS, and ElasticMQ.

## Prerequisites and local files

- Windows with Docker Desktop and Docker Compose available.
- Python 3.12 for preparation, training, evaluation, replay, and reports.
- The TabFormer CSV at `data/input/tabformer/card_transaction.v1.csv`.
- Several GB of free disk for the source, prepared Parquet, model artifacts,
  Docker volumes, and decision parts.

Inputs, prepared data, trained models, and runtime state under `data/` are
ignored by Git. Keep the source CSV and any model artifacts needed for future
replays outside the repository as well. The JSON files under `evidence/` are
the small, versioned reports for the runs described here.

From PowerShell at the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
docker compose config -q
```

## Prepare, train, calibrate, and evaluate

On a clean checkout with the source CSV in place:

```powershell
python -m fraudshield_tabformer_prepare --source data/input/tabformer/card_transaction.v1.csv --output data/prepared/tabformer --threads 4 --memory-limit 8GB
python -m fraudshield_tabformer_train --prepared data/prepared/tabformer --output data/artifacts/m2/xgboost_tabformer_v1.joblib --threads 4 --estimators 500 --early-stopping-rounds 40
```

The preparation command refuses to overwrite an existing output directory. To
repeat preparation, choose a new output path and pass that path to the trainer.
The current split is 5 million train, 5 million validation, and 14,386,900 test
rows. Test labels are stored separately from replay features.

Calibrate only on validation. The command compares review budgets of 2%, 5%,
10%, and 15%, picks the budget with the highest validation alert F1, and selects
the BLOCK threshold with maximum validation recall at the 95% precision target.
It writes a candidate without replacing the active policy:

```powershell
python -m fraudshield_policy_calibrate --model data/artifacts/m2/xgboost_tabformer_v1.joblib --validation data/prepared/tabformer/validation.parquet --output data/artifacts/m2/tabformer_policy_calibration.json --policy-output data/artifacts/m2/tabformer_policy_candidate.json
python -m fraudshield_tabformer_evaluate --model data/artifacts/m2/xgboost_tabformer_v1.joblib --test data/prepared/tabformer/test.parquet --policy data/artifacts/m2/tabformer_policy_candidate.json --output data/artifacts/m2/tabformer_policy_test_evaluation.json
```

The test command evaluates a locked candidate; do not use its results to tune
that candidate. The selected M7 policy and its validation/test reports are in
`evidence/tabformer/policy-m7-*.json`. To activate the selected local policy,
copy it beside the model and restart the worker:

```powershell
Copy-Item data/artifacts/m2/tabformer_policy_candidate.json data/artifacts/m2/xgboost_tabformer_v1.policy.json -Force
docker compose up -d --build kafka scoring-worker prometheus grafana
```

## Start services and check health

Start the core scoring and observability services after the model and policy
exist:

```powershell
docker compose up -d --build kafka scoring-worker prometheus grafana
docker compose ps
Invoke-RestMethod http://localhost:9090/api/v1/targets
Invoke-WebRequest -UseBasicParsing http://localhost:8000/metrics
```

The worker metrics endpoint is `http://localhost:8000/metrics`; Prometheus is
at `http://localhost:9090`; Grafana is at `http://localhost:3000`. In Grafana,
open the `FraudShield Streaming` dashboard in the `FraudShield` folder. Kafka
is `localhost:9092` from the host and `kafka:29092` from a Compose container.
Grafana's first-run login is `admin` / `admin`. Compose does not mount a
Grafana data volume, so its login and UI-only changes are container-local. If
the local password is unknown, recreating only that container resets its local
state; the provisioned dashboard is restored from the repository:

```powershell
docker compose up -d --force-recreate grafana
```

Prometheus history is also container-local and is lost if its container is
recreated. Dashboard and scrape configuration remain in the repository.

For the separate log services, start SeaweedFS and ElasticMQ, then Fluent Bit:

```powershell
docker compose up -d seaweedfs elasticmq
docker compose --profile logs up -d fluent-bit
```

The log adapters are Python components rather than a Compose worker command.
The deterministic unit coverage is in `tests/unit/test_log_pipeline.py`.
Fluent Bit reads JSONL files from `data/logs/`; the profile sends raw objects to
the local SeaweedFS S3 endpoint. Queue retry and redrive configuration is in
`config/elasticmq.conf`.

Run the live smoke from the worker container after starting SeaweedFS and
ElasticMQ. Use a new run ID for each run. The smoke creates two raw and two
curated objects in the local `fraudshield-logs` bucket and leaves them there:

```powershell
docker compose exec -T scoring-worker python -m fraudshield_log_smoke --s3-endpoint http://seaweedfs:8333 --sqs-endpoint http://elasticmq:9324 --run-id m8-log-smoke-001 --output /app/data/artifacts/m4/log-smoke.json
Copy-Item data/artifacts/m4/log-smoke.json evidence/m4/live-smoke.json -Force
```

The report records direct ingestion/normalization, orphan reconciliation, and
idempotent reconciliation. A passing report is in `evidence/m4/live-smoke.json`.

## Replay and benchmark

For a bounded smoke run, use a fresh run ID. The producer runs from the host;
the benchmark must run inside the worker because the Parquet sink is in a named
Docker volume:

```powershell
python -m fraudshield_replay --source data/prepared/tabformer/replay.parquet --bootstrap-servers localhost:9092 --events 100000 --batch-size 10000 --target-rate 6000 --run-id m8-smoke-100k-001
docker compose exec -T scoring-worker python -m fraudshield_benchmark --run-id m8-smoke-100k-001 --expected 100000 --sink-dir /app/data/artifacts/m3/tabformer_decisions --report-dir /app/data/artifacts/m5
```

For a full holdout replay, use a new run ID and set `--events 14386900`. A full
replay takes tens of minutes and appends decisions to the persistent sink. The
M6 8,000/s run and its reports are the reference; the sustainable rate changes
with index size and machine state, so measure backlog and latency instead of
assuming a universal rate. The benchmark checks row count, unique decision IDs,
and unique transaction IDs. Its latency is publication timestamp to decision
creation; it excludes Parquet write and Kafka offset commit.

Useful M6 examples and exact commands are recorded in
`evidence/tabformer/producer-m6-full-paced-8k.json` and
`evidence/tabformer/benchmark-m6-full-paced-8k.json`.

## Data and evidence map

- `evidence/m2-v2/`: IEEE-CIS v1/v2 comparison, policy, holdout, and streaming.
- `evidence/m5/`: earlier M5 load and unique-holdout summaries.
- `evidence/tabformer/`: preparation manifest, v3 test evaluation, replay
  reports, full M6 benchmark, and M7 policy calibration/evaluation.
- `evidence/m4/live-smoke.json`: local S3/SQS log ingestion and reconciliation
  smoke from the final M8 handoff.
- `evidence/m8/final-health.json`: Compose, worker, Prometheus, Grafana, and log
  smoke status captured at handoff.
- `tests/unit/test_log_pipeline.py`: deterministic log ingest, reconciliation,
  and invalid-message coverage.
- `config/grafana/dashboards.json` and `config/grafana/provisioning/`: dashboard
  and data-source provisioning.

See `evidence/README.md` for the report-by-report index and limitations.

## Stop and preserve state

To stop containers without removing named volumes or the current container
state:

```powershell
docker compose stop
```

`docker compose down` removes containers and the Compose network but keeps named
volumes. It also removes container-local Grafana/Prometheus history. Do not use
`docker compose down --volumes`, `docker volume prune`, or
manually remove the decision volume as routine cleanup. Those actions can erase
Kafka offsets, object data, the Parquet decisions, and the SQLite idempotency
index. Back up required state before any intentional destructive reset.

The worker sink and idempotency index share the named volume mounted at
`/app/data/artifacts/m3/tabformer_decisions`. Removing only Parquet parts while
keeping the SQLite index, or removing only the index while keeping parts, can
make counts and recovery inconsistent. Preserve the directory as one unit.

## Completion and known limits

M1-M8 close the current local project roadmap. M8 completes the runbook,
configuration map, evidence index, and safe stop instructions. The single-node
topology, temporal PR-AUC drop, and lower-than-validation BLOCK precision remain
known limits; they are recorded in the M6/M7 evidence and are not hidden by
roadmap completion.
