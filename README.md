# FraudShield

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![XGBoost](https://img.shields.io/badge/XGBoost-ML-EC6B23?logo=xgboost&logoColor=white)
![scikit--learn](https://img.shields.io/badge/scikit--learn-ML-F7931E?logo=scikitlearn&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-Analytics-FFF000?logo=duckdb&logoColor=black)
![Apache Parquet](https://img.shields.io/badge/Apache%20Parquet-Columnar-50ABF1)
![SQLite](https://img.shields.io/badge/SQLite-Index-003B57?logo=sqlite&logoColor=white)
![SeaweedFS](https://img.shields.io/badge/SeaweedFS-S3%20storage-55A44E)
![ElasticMQ](https://img.shields.io/badge/ElasticMQ-SQS%20queue-5C4EE5)
![Fluent Bit](https://img.shields.io/badge/Fluent%20Bit-Logging-49BDA5?logo=fluentbit&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-Dashboard-F46800?logo=grafana&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-Tests-0A9EDC?logo=pytest&logoColor=white)

FraudShield é uma plataforma para detecção de fraudes em
transações via streaming combinada ao componente de logs usa ideias de auditoria e observabilidade inspirada à
plataforma Alexandria, do Nubank. O fluxo combina preparação de dados, treinamento e avaliação
temporal de um modelo XGBoost, replay em Kafka, decisão em lote, persistência
idempotente e observabilidade com Prometheus e Grafana.

## Arquitetura atual

```mermaid
flowchart LR
    CSV[(IBM TabFormer CSV)] --> PREP[DuckDB: ordenação e splits temporais]
    PREP --> PARQ[(Parquet de treino, validação e teste)]
    PARQ --> TRAIN[Treino XGBoost v3]
    TRAIN --> MODEL[(Modelo e política local)]
    PARQ --> REPLAY[Publicador de replay]
    REPLAY --> RAW[Kafka: transactions.raw]
    RAW --> WORKER[Worker de scoring em lote]
    MODEL --> WORKER
    WORKER --> DEC[Kafka: fraud.decisions]
    WORKER --> SINK[(Parquet particionado + índice SQLite)]
    WORKER --> METRICS[/Métricas HTTP :8000/]
    METRICS --> PROM[Prometheus :9090]
    PROM --> GRAF[Grafana :3000]

    LOGS[Arquivos JSONL locais] -. perfil logs .-> FB[Fluent Bit]
    FB -. objetos brutos .-> S3[(SeaweedFS / S3)]
    S3 -. smoke e adaptadores Python .-> Q[ElasticMQ / SQS]
```

O caminho principal de transações está implementado e foi reproduzido localmente: o publicador envia eventos sem rótulo ao Kafka, o worker aplica o modelo e publica decisões em `fraud.decisions`, além de gravar decisões em
Parquet com índice SQLite para evitar duplicatas após reentrega/reinício. O
sink de decisões usa um volume Docker nomeado.

SeaweedFS, ElasticMQ e Fluent Bit estão disponíveis para o fluxo separado de
logs. O smoke de M4 verificou ingestão, normalização, reconciliação e
idempotência dos adaptadores Python. Fluent Bit envia arquivos JSONL para
objetos brutos no SeaweedFS. Ainda não há um serviço de ingestão contínuo que
publique cada objeto na fila nem um worker de logs sempre ativo; portanto, o
diagrama pontilhado indica integração parcial. Essa extensão foi deixada para
depois para evitar adicionar consumo de recursos aos demais projetos locais.

## Serviços locais

| Serviço | Papel | Persistência configurada |
| --- | --- | --- |
| Kafka (KRaft) | Transporte de transações e decisões | Volume `kafka_data` |
| `scoring-worker` | Inferência em lote, publicação e sink idempotente | Volume `tabformer_decisions` |
| Prometheus | Coleta de métricas do worker | Sem volume de dados |
| Grafana | Dashboard provisionado | Configuração no repositório; estado da UI no container |
| SeaweedFS | Objetos S3 do fluxo de logs | Volume `seaweed_data` |
| ElasticMQ | Fila compatível com SQS do fluxo de logs | Estado local do container |
| Fluent Bit | Envio de JSONL para SeaweedFS | Perfil Compose `logs` |

Prometheus e Grafana não têm volumes de dados no Compose atual. Recriar seus
containers apaga histórico de métricas e alterações feitas apenas pela UI do
Grafana; os dashboards e a configuração de scrape versionados continuam
disponíveis. Não use `docker compose down --volumes` ou `docker volume prune`
sem intenção de apagar também os dados persistidos do Kafka, SeaweedFS e sink.

## Execução

Consulte [`docs/runbook.md`](docs/runbook.md) para o fluxo reproduzível de
preparo, treino, calibração, avaliação, inicialização dos serviços e replay.
Os comandos centrais são:

```powershell
python -m fraudshield_tabformer_prepare --source data/input/tabformer/card_transaction.v1.csv --output data/prepared/tabformer --threads 4 --memory-limit 8GB
python -m fraudshield_tabformer_train --prepared data/prepared/tabformer --output data/artifacts/m2/xgboost_tabformer_v1.joblib --threads 4 --estimators 500 --early-stopping-rounds 40
docker compose up -d --build kafka scoring-worker prometheus grafana
python -m fraudshield_replay --source data/prepared/tabformer/replay.parquet --events 100000 --target-rate 6000 --run-id local-smoke-100k
```

O arquivo CSV, Parquet preparado e modelos ficam em `data/` e não são
versionados. Para executar um replay, o modelo local esperado pelo worker deve
estar presente. Grafana fica em `http://localhost:3000`, Prometheus em
`http://localhost:9090` e Kafka recebe conexões locais em `localhost:9092`.

## Desempenho observado

No replay local integral das 14.386.900 transações de teste, o pipeline
persistiu 14.386.900 decisões únicas. A execução M6 limitada a 8.000 eventos/s
mediu throughput de 6.582 decisões/s, p50 de 92,8 s e p95 de 357,3 s. A taxa e
a latência variam com o tamanho do índice SQLite, estado da máquina e backlog;
esses números descrevem uma máquina local com um broker e um worker, não uma
garantia de capacidade de produção. Evidências e limitações estão em
[`evidence/README.md`](evidence/README.md).

## Marcos

- [x] **M1–M2:** preparação temporal do TabFormer, treino XGBoost e avaliação.
- [x] **M3:** replay e scoring Kafka com persistência idempotente.
- [x] **M4:** armazenamento de objetos e smoke dos adaptadores do pipeline de logs.
- [x] **M5–M6:** métricas, dashboard e benchmarks locais de carga/latência.
- [x] **M7:** calibração da política na validação e medição no holdout temporal.
- [x] **M8:** runbook, inventário de evidências e instruções para preservar estado.

M1–M8 encerram o roadmap da prova de conceito local. Isso não significa que
seja uma implantação de produção ou que o pipeline de logs esteja completo.
