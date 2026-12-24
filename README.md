# FraudShield

![Status](https://img.shields.io/badge/status-em%20desenvolvimento-f0ad4e)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)

## Sobre o projeto

O **FraudShield** reúne engenharia de dados e machine learning para simular um
sistema de detecção de fraudes em streaming. O projeto também se inspira no
**Alexandria**, plataforma de logs desenvolvida pelo time de engenharia do
Nubank, especialmente nos conceitos de auditoria, observabilidade e integridade
dos logs.

## Objetivo

Construir uma solução reproduzível que seja capaz de:

- preparar e validar dados da competição **IEEE-CIS Fraud Detection**;
- treinar e comparar um baseline com um modelo XGBoost;
- avaliar o modelo em períodos temporais separados, evitando vazamento de dados;
- publicar transações no Kafka e processá-las com um serviço de scoring;
- classificar cada transação como `APPROVE`, `REVIEW` ou `BLOCK`;
- persistir transações e decisões em arquivos Parquet de forma idempotente;
- coletar e processar logs estruturados em um fluxo inspirado no padrão Alexandria;
- acompanhar latência, throughput, filas e erros por meio de dashboards;
- testar reentrega, recuperação de falhas, DLQ e ausência de duplicatas lógicas.

## Arquitetura proposta

O diagrama apresenta a arquitetura-alvo ao final dos marcos. No primeiro fluxo
de streaming, o sink gravará Parquet localmente; a integração com o SeaweedFS
será acrescentada junto ao pipeline de armazenamento de objetos.

```mermaid
flowchart LR
    D[(IEEE-CIS)] --> P[Preparação com DuckDB]
    P --> T[Treino e validação]
    T --> M[(Modelo e schema)]
    P --> R[Replay de transações]
    R --> K[Kafka<br/>transactions.raw]
    K --> S[Scoring XGBoost]
    M --> S
    S --> F[Kafka<br/>fraud.decisions]
    K --> Q[Sink Parquet]
    F --> Q
    Q --> O[(SeaweedFS)]

    A[Aplicações] -. logs JSON .-> FB[Fluent Bit]
    FB --> AC[Acumulador]
    AC --> LR[(SeaweedFS<br/>logs-raw)]
    AC --> E[ElasticMQ]
    LR --> W[Worker de logs]
    E --> W
    W --> LC[(SeaweedFS<br/>logs-curated)]

    A -. métricas .-> PR[Prometheus]
    PR --> G[Grafana]
    O --> DB[DuckDB]
    LC --> DB
```

O fluxo adota processamento com reentrega e efeitos idempotentes. Os offsets ou
mensagens só deverão ser confirmados depois da persistência correspondente. No
pipeline de logs, uma rotina de reconciliação recuperará objetos gravados que
eventualmente não tenham sido publicados na fila após uma interrupção.

## Tecnologias

| Área | Tecnologias | Responsabilidade |
| --- | --- | --- |
| Linguagem | Python 3.12 | Preparação, treinamento e serviços da aplicação |
| Machine learning | scikit-learn e XGBoost | Pré-processamento, baseline, treino e inferência |
| Dados analíticos | DuckDB e Apache Parquet | Recortes, consultas e persistência colunar |
| Streaming | Apache Kafka em modo KRaft | Transporte de transações e decisões |
| Armazenamento | SeaweedFS com API compatível com S3 | Objetos de transações, decisões e logs |
| Filas | ElasticMQ com API compatível com SQS | Notificações, retentativas e DLQ de logs |
| Coleta de logs | Fluent Bit | Encaminhamento de logs JSON dos serviços |
| Observabilidade | Prometheus e Grafana | Métricas, alertas e dashboards |
| Infraestrutura | Docker Desktop, Docker Compose e WSL2 | Execução local e isolamento dos componentes |
| Testes | pytest | Testes unitários, de integração e de aceite |

As versões exatas das imagens e bibliotecas serão fixadas conforme cada
componente for implementado e validado.

## Estado atual

M1 e M2 estão concluídos. A preparação valida contratos de eventos e executa
o fluxo temporal abaixo, inclusive com dados sintéticos para testes:

```text
CSV de transações + CSV de identidade
→ validação de qualidade
→ LEFT JOIN por TransactionID
→ ordenação por TransactionDT e TransactionID
→ treino, validação e teste em Parquet
→ replay sem isFraud
→ relatório de qualidade e manifesto com hashes
```

O fluxo sintético está coberto por testes automatizados. O dataset IEEE-CIS
foi preparado e usado no treinamento M2; os resultados iniciais estão em
`data/artifacts/m2/validation_metrics.json`. O XGBoost v1 obteve PR-AUC de
0,5761 na validação e 0,5136 no teste temporal. Uma busca limitada a quatro
ajustes, usando apenas treino e validação para selecionar o candidato, escolheu
o XGBoost v2 sem peso extra para fraude: PR-AUC de 0,6247 na validação e 0,5611
no mesmo teste temporal. A política v2 seleciona o limite de `BLOCK` pelo F1 da
validação e o de `REVIEW` para os 10% maiores scores da validação. O teste v1
já era conhecido antes desse experimento; portanto, não representa uma nova
amostra completamente cega. Os resultados completos estão em `evidence/m2-v2/`.

## Dados e avaliação

O modelo utilizará os arquivos `train_transaction.csv` e
`train_identity.csv` da competição
[IEEE-CIS Fraud Detection](https://www.kaggle.com/competitions/ieee-fraud-detection/data).

Os registros serão associados por `TransactionID`, ordenados por
`TransactionDT` e divididos inicialmente da seguinte forma:

| Período | Quantidade inicial | Uso |
| --- | ---: | --- |
| Primeiro recorte | 120.000 | Treinamento |
| Segundo recorte | 30.000 | Validação e escolha dos limiares |
| Terceiro recorte | 50.000 | Teste final e replay no Kafka |

A coluna `isFraud` será mantida fora das features e dos eventos de inferência.
As métricas previstas incluem PR-AUC, precision, recall, matriz de confusão e
desempenho por janela temporal.

### Expansão com IBM TabFormer

O dataset TabFormer está disponível localmente em
`data/input/tabformer/card_transaction.v1.csv`. É um conjunto sintético com
24.386.900 linhas, 29.757 fraudes e 15 colunas. O preparo ordena por timestamp
de calendário e depois por usuário/cartão, mapeia `Is Fraud?` (`Yes`/`No`) para
`isFraud` (`1`/`0`) e cria IDs sequenciais estáveis para os eventos. A divisão
temporal atual usa 5 milhões para treino, 5 milhões para validação e 14.386.900
para teste/replay; os rótulos ficam em `test_labels.parquet`, fora do replay.

```powershell
python -m fraudshield_tabformer_prepare --threads 4 --memory-limit 8GB
python -m fraudshield_tabformer_train --threads 4 --estimators 500 --early-stopping-rounds 40
python -m fraudshield_tabformer_evaluate
```

O preparo materializa a ordenação em Parquet e grava os recortes sem manter a
tabela inteira em memória do Python. O trainer usa codificação ordinal fixa
ajustada no treino para campos categóricos de alta cardinalidade, evitando
one-hot de milhares de colunas. As janelas de treino e validação têm
prevalências distintas (0,104% e 0,170%); isso deve ser considerado ao escolher
pesos e limiares. Os registros são distintos, mas compartilham usuários e
cartões entre períodos. Para replay, o publicador monta o contrato JSON direto
das linhas confiáveis do Parquet e envia em lotes maiores, reduzindo validação
por evento e sincronizações frequentes com Kafka.

O XGBoost v3 terminou 74 iterações, com PR-AUC 0,6599 na validação. No teste
temporal de 14.386.900 linhas, obteve PR-AUC 0,4828. `BLOCK` teve precision
94,3% e recall 44,2%; `REVIEW` + `BLOCK` alcançaram recall 68,5% e precision
0,77%. O limite de revisão selecionado na validação gera uma fila grande nesse
recorte e precisa ser calibrado para capacidade operacional real.

O worker está configurado para o v3, lote de 25.000 e índice SQLite persistente
em volume Docker. No sink sobre o bind mount do OneDrive, o lote de 10 mil
ficou perto de 1.300 decisões/s. Com o volume Docker, 100 mil decisões únicas
foram persistidas em 7,40 s (13.510/s), e 1 milhão em 60,20 s (16.612/s).
O replay integral enviou e persistiu todas as 14.386.900 transações distintas,
sem decisões duplicadas nem lotes falhos. O produtor publicou a 36.132 eventos/s
em 398,17 s. Do primeiro envio à última decisão, o pipeline levou 2.235,06 s,
com taxa de 6.437 decisões/s e latência p50/p95/p99 de 708 / 1.669 / 1.806 s.
Essa latência alta reflete o backlog gerado pelo produtor, que publicou muito
mais rápido do que o worker conseguiu consumir. Após a execução, uma amostra
mostrou 2,48 GiB no worker e 681 MiB no Kafka, em um limite Docker de 7,456 GiB;
são valores pontuais, não picos. Como o sink usa um volume Docker nomeado, o
benchmark é executado dentro do contêiner. As evidências estão em
`evidence/tabformer/`.

## Contratos principais

| Tópico Kafka | Chave | Conteúdo |
| --- | --- | --- |
| `transactions.raw` | `transaction_id` | Transação sem o rótulo `isFraud` |
| `fraud.decisions` | `transaction_id` | Score, decisão, modelo e correlação |
| `transactions.dlq` | `transaction_id` | Evento inválido ou falha irrecuperável |

Cada decisão será vinculada a um `schema_version`, `model_version`,
`correlation_id` e `run_id`. O mesmo pipeline de pré-processamento deverá ser
usado no treinamento e na inferência em streaming.

## Roadmap

- [x] **M1 — Ambiente e dados:** IEEE-CIS e TabFormer preparados com rótulos
  separados das features e dos eventos de inferência.
- [x] **M2 — Modelo:** XGBoost v1/v2 no IEEE-CIS e v3 treinado com 5 milhões
  de transações TabFormer; avaliação temporal em 14.386.900 registros.
- [x] **M3 — Streaming:** replay integral de 14.386.900 eventos distintos,
  decisões únicas persistidas e índice SQLite validado após reinício do worker.
- [x] **M4 - Objetos e pipeline de logs:** smoke ao vivo validado em `evidence/m4/live-smoke.json`; cobertura deterministica em `tests/unit/test_log_pipeline.py`.
- [x] **M5 — Observabilidade e carga:** Prometheus/Grafana e cargas de 100 mil,
  1 milhão e 14,39 milhões concluídas localmente; evidências em `evidence/`.
- [x] **M6 - Desempenho:** replay integral validado com 14.386.900 eventos; throughput de 6.582/s e p95 de 357 s.
- [x] **M7 - Politica operacional:** politica v3 calibrada em validacao para 2% de alertas, com alvo de 95% de precisao em BLOCK; holdout temporal medido sem retunagem.
- [x] **M8 - Entrega reproduzivel:** runbook, indice de evidencias, mapa de configuracao e preservacao de estado em `docs/runbook.md` e `evidence/README.md`.

### Medicoes de otimizacao M6

O sink grava o indice idempotente SQLite em um volume Docker e usa cache de
256 MiB. O replay aceita `--target-rate` para limitar publicacao e reduzir a
formacao de filas. No replay integral de 14.386.900 eventos a 8.000 eventos/s,
foram persistidas 14.386.900 decisoes e transacoes unicas em 2.186 s, com
throughput de 6.582 decisoes/s, p50 de 92,8 s e p95 de 357,3 s. O replay
anterior sem limite registrou 6.437 decisoes/s, p50 de 707,9 s e p95 de
1.669,2 s. O throughput subiu 2,2%; p50 caiu 86,9% e p95 caiu 78,6%.

A comparacao de gravacao em amostras de 100 mil mediu 30,6 s no primeiro
ensaio e 4,6 s depois de ampliar o cache. Como a segunda execucao tambem pode
se beneficiar do cache de arquivos do sistema, esse numero nao isola o efeito
do cache SQLite. Depois de acumular cerca de 30 milhoes de IDs no indice, uma
calibracao a 6.000 eventos/s sustentou 3.578 decisoes/s com p95 de 13,0 s.
A taxa deve ser recalibrada conforme o volume atual do indice. Os resultados
completos estao em
`evidence/tabformer/benchmark-m6-*.json` e `evidence/tabformer/producer-m6-*.json`.

Exemplo para limitar o replay a uma taxa aproximada da capacidade do worker:

```powershell
python -m fraudshield_replay --source data/prepared/tabformer/replay.parquet --events 14386900 --target-rate 6000 --run-id m6-paced-full-001
python -m fraudshield_benchmark --run-id m6-paced-full-001 --expected 14386900
```

### Calibracao M7

A calibracao usou os 5 milhoes de registros de validacao, comparando orcamentos
de alertas de 2%, 5%, 10% e 15%. A politica ativa escolhe o melhor F1 de alertas
entre essas capacidades (2%) e seleciona BLOCK para maximizar recall na
validacao com precisao minima de 95%. Os limites sao REVIEW >= 0,547975 e
BLOCK >= 0,973960. A calibracao nao usa o teste para escolher limites.

Na validacao, a politica cobre 75,1% das fraudes com 2% de alertas; a precisao
dos alertas e 6,37%. No teste temporal, os alertas cairam de 9,93% para 2,10%,
a precisao subiu de 0,77% para 3,08% e o recall caiu de 68,5% para 57,8%. O F1
dos alertas subiu de 0,0153 para 0,0585. BLOCK teve 90,6% de precisao no teste,
abaixo dos 95,1% medidos na validacao, sinal de mudanca entre periodos. Monitore
esse desvio antes de tratar o alvo de precisao como garantia em producao.

A politica aplicada esta em `data/artifacts/m2/xgboost_tabformer_v1.policy.json`.
Para recalibrar e avaliar uma politica candidata:

```powershell
python -m fraudshield_policy_calibrate --block-precision-target 0.95 --policy-output data/artifacts/m2/tabformer_policy_m7_candidate.json
python -m fraudshield_tabformer_evaluate --policy data/artifacts/m2/tabformer_policy_m7_candidate.json --output data/artifacts/m2/tabformer_policy_m7_test_evaluation.json
```

Relatorios de validacao, politica anterior, candidata e teste estao em
`evidence/tabformer/policy-m7-*.json`. M8 conclui a entrega reproduzivel;
consulte `docs/runbook.md` para a sequencia atual.

## Historico M5 e resultados anteriores

A se??o abaixo preserva comandos e medi??es hist?ricas do M5. Para a sequ?ncia
atual de execucao M1-M8 e o modelo TabFormer v3, use [`docs/runbook.md`](docs/runbook.md).

Use Python 3.12 e instale as dependências com `python -m pip install -e ".[dev]"`.
O worker usa o modelo local `data/artifacts/m2/xgboost_v2.joblib` e sua política
`data/artifacts/m2/xgboost_v2.policy.json`. Gere ambos após preparar os dados:

```powershell
python -m fraudshield_experiment
python -m fraudshield_experiment --promote
python -m fraudshield_model_evaluation
```

O modelo v1 permanece em `data/artifacts/m2/xgboost.joblib` para comparação.
Os artefatos em `data/` não são versionados no Git.

```powershell
python -m pytest -q
docker compose up -d --build kafka scoring-worker prometheus grafana
docker compose ps
Invoke-RestMethod 'http://localhost:9090/api/v1/targets'
```

No Prometheus, o target `scoring-worker:8000` deve estar `UP`. O dashboard
`FraudShield Streaming` é provisionado no Grafana em `http://localhost:3000`.
O Kafka expõe `localhost:9092` para o host e `kafka:29092` para o worker.

Execute primeiro 50 mil eventos. Guarde o `run_id` impresso pelo replay e use-o
no benchmark. O benchmark só termina quando a contagem única esperada estiver
persistida; ele grava um JSON em `data/artifacts/m5/`.

```powershell
python -m fraudshield_replay --events 50000 --run-id m5-50k-001
python -m fraudshield_benchmark --run-id m5-50k-001 --expected 50000
```

O arquivo `train_transaction.csv` baixado contém 590.540 transações com rótulo e
IDs únicos. O preparo inicial usa somente 200.000: 120.000 no treino, 30.000 na
validação e 50.000 no teste/replay. As outras 390.540 podem ampliar o teste
temporal para 440.540 transações distintas, sem alterar treino e validação.
Gere esse recorte em outro diretório para preservar o teste original:

```powershell
python -m fraudshield_prepare --transactions data/input/train_transaction.csv --identity data/input/train_identity.csv --output data/prepared/ieee-cis-full-holdout --train-rows 120000 --validation-rows 30000 --test-rows 440540 --memory-limit 2GB
python -m fraudshield_replay --source data/prepared/ieee-cis-full-holdout/replay.parquet --events 440540 --run-id m5-unique-440540-001
python -m fraudshield_benchmark --run-id m5-unique-440540-001 --expected 440540
```

Esse replay contém registros distintos do treino e da validação. Os primeiros
50 mil já foram usados na avaliação anterior; os outros 390.540 ainda não
tinham sido avaliados. IDs únicos não garantem independência estatística entre
transações de uma mesma pessoa ou dispositivo.

Para medir a capacidade do pipeline acima do número de registros disponíveis,
repita com um `run_id` novo para 1 milhão:

```powershell
python -m fraudshield_replay --events 1000000 --run-id m5-1m-001
python -m fraudshield_benchmark --run-id m5-1m-001 --expected 1000000
```

O replay de 1 milhão percorre o recorte de 50 mil transações vinte vezes,
acrescentando um número de ciclo ao ID para manter decisões distintas. Isso
mede a carga do pipeline, não a qualidade estatística do modelo em 1 milhão de
transações originais. O relatório do replay mede a publicação no Kafka; o
relatório do benchmark mede as decisões únicas, a taxa do pipeline e a latência
entre envio e criação da decisão. Para a latência até o commit, consulte o
histograma `fraudshield_replay_to_decision_seconds` no Prometheus. Registre
também hardware, CPU e memória dos contêineres durante cada execução, por
exemplo com `docker stats`.

O sink novo grava lotes em `data/artifacts/m3/decisions_batches/`. O arquivo
`data/artifacts/m3/decisions.parquet` é o artefato histórico de M3 e não é
alterado por M5. Não remova o diretório de lotes entre reinícios do worker:
ele reconstrói os IDs persistidos para evitar duplicatas no Parquet.

### Resultado local de M5 com XGBoost v1

| Carga | Decisões únicas | Duração do pipeline | Taxa do pipeline | p50 / p95 / p99 até a decisão |
| --- | ---: | ---: | ---: | --- |
| 50.000 | 50.000 | 34,58 s | 1.446/s | 1,41 / 6,97 / 10,00 s |
| 1.000.000 | 1.000.000 | 493,58 s | 2.026/s | 5,89 / 6,25 / 9,67 s |

O Prometheus coletou `scoring-worker:8000` com estado `UP` e o Grafana carregou
dez painéis. Após o teste de 1 milhão, o worker foi reiniciado e dez eventos
do smoke test foram reenviados: o Parquet continuou com dez IDs únicos para
aquele `run_id`. Uma amostra de `docker stats` durante a carga maior registrou
365,3 MiB para o worker e 4,488 GiB para o Kafka, em um Docker Desktop com limite
de 7,456 GiB. Esses valores são uma amostra, não máximos. A latência da tabela
termina na criação da decisão; o histograma do Prometheus também inclui a
gravação Parquet e o commit do offset. Consulte
[`evidence/m5/results-2026-12-24.json`](evidence/m5/results-2026-12-24.json)
para parâmetros, contagens e valores exatos. A medição descreve apenas esta
topologia local de um broker e um worker.

### Resultado local com XGBoost v2

| Carga | Decisões únicas | Duração do pipeline | Taxa do pipeline | p50 / p95 / p99 até a decisão |
| --- | ---: | ---: | ---: | --- |
| 50.000 | 50.000 | 41,87 s | 1.194/s | 2,66 / 13,83 / 16,92 s |
| 440.540 sem repetição | 440.540 | 271,29 s | 1.624/s | 7,12 / 7,77 / 17,08 s |
| 1.000.000 | 1.000.000 | 517,27 s | 1.933/s | 6,21 / 6,61 / 9,74 s |

No teste temporal de 50 mil, a PR-AUC subiu de 0,514 (v1) para 0,561 (v2).
A precisão de `BLOCK` subiu de 66,1% para 72,1% e o recall de 39,9% para 42,6%.
Fraudes em `APPROVE` caíram de 786 para 680, e transações legítimas em `BLOCK`
caíram de 420 para 338. O total de alertas (`REVIEW` + `BLOCK`) subiu de 4.813
para 5.114. No replay de 1 milhão, esses resultados se repetem vinte vezes,
pois a fonte contém as mesmas 50 mil transações originais. Os números completos
estão em [`evidence/m2-v2/`](evidence/m2-v2/). A melhora de detecção teve um
custo de throughput na mesma topologia local; ela não altera a necessidade de
definir custos e capacidade de revisão para uma política de negócio real. O
replay de 440.540 eventos usou cada transação disponível fora de treino e
validação apenas uma vez; seus IDs de decisão e transação foram todos únicos.
Nesse teste temporal ampliado, a PR-AUC foi 0,461 na v1 e 0,497 na v2. As
fraudes em `APPROVE` caíram de 7.208 para 6.250, e transações legítimas em
`BLOCK` caíram de 3.511 para 3.048. A PR-AUC de ambas as versões foi menor no
período ampliado do que nas primeiras 50 mil transações, sinal de que a
avaliação curta não representava todo o período. Consulte
[`evidence/m5/unique-440540-2026-12-24.json`](evidence/m5/unique-440540-2026-12-24.json)
e [`evidence/m2-v2/full_holdout_evaluation.json`](evidence/m2-v2/full_holdout_evaluation.json).

---

