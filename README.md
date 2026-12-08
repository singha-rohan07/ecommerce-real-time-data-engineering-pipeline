# Real-Time E-commerce Data Platform

An end-to-end Data Engineering platform that simulates e-commerce events, processes them with Spark Structured Streaming, and builds tested analytical models in PostgreSQL and Snowflake, orchestrated by Apache Airflow and run locally with Docker Compose.

**Stack:** Python · Kafka · Spark 3.5.1 · PostgreSQL 15 · Snowflake · dbt Core · Airflow 2.10.5 · Docker

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Pipeline](#data-pipeline)
- [Data Quality](#data-quality)
- [dbt Documentation](#dbt-documentation)
- [Getting Started](#getting-started)
- [Running the Pipelines](#running-the-pipelines)
- [Data Validation](#data-validation)
- [Configuration and Persistence](#configuration-and-persistence)
- [Troubleshooting](#troubleshooting)
- [Dashboards](#dashboards)
- [Developer Command Reference](#developer-command-reference)
- [Roadmap](#roadmap)

## Overview

The platform covers the path from event generation to analytics-ready datasets:

- Generate simulated e-commerce events with Python and publish them to Kafka.
- Process the stream with Spark Structured Streaming into Bronze, Silver and Gold layers.
- Serve Gold metrics from PostgreSQL.
- Export Gold datasets as Parquet and load them into Snowflake.
- Model and test the data with dbt.
- Orchestrate batch workflows with Airflow and generate dbt documentation.

It contains two complementary analytical pipelines: a **PostgreSQL pipeline** for serving metrics and a **Snowflake pipeline** for cloud warehousing and modeling.

## Architecture

```mermaid
flowchart LR
    P[Python producer] --> K[(Kafka<br/>ecommerce_events)]
    K --> S[Spark Structured Streaming]

    subgraph Lake[Data Lake]
        B[Bronze] --> SI[Silver] --> G[Gold]
    end

    S --> B

    G --> PG[(PostgreSQL<br/>serving tables)]
    PG --> D1[dbt PostgreSQL]

    G --> EX[Parquet export]
    EX --> SF[(Snowflake RAW)]
    SF --> D2[dbt Snowflake]

    AF{{Apache Airflow}} -. orchestrates .-> PG
    AF -. orchestrates .-> D1
    AF -. orchestrates .-> EX
    AF -. orchestrates .-> D2
```

Kafka ingestion and the Spark streaming applications run independently. Airflow coordinates only the batch and analytical steps.

### Data Lake Layers

| Layer | Responsibility |
|---|---|
| Bronze | Stores the initially ingested streaming events |
| Silver | Holds cleaned and transformed records |
| Gold | Holds analytical datasets for downstream use |

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Event generation, ingestion, processing and automation |
| Apache Kafka | Event streaming and message transport |
| Apache Spark 3.5.1 | Distributed processing and Structured Streaming |
| Data Lake (Parquet) | Bronze, Silver and Gold storage |
| PostgreSQL 15 | Serving-ready analytical metrics |
| Snowflake | Cloud data warehouse |
| dbt Core | SQL transformations, modeling and tests |
| Apache Airflow 2.10.5 | Workflow orchestration |
| Docker and Docker Compose | Local infrastructure |
| pgAdmin | PostgreSQL administration |
| Git | Version control |

## Data Pipeline

### 1. Event Ingestion

A Python producer generates simulated events and publishes them to the Kafka topic `ecommerce_events`. Kafka decouples event generation from processing.

### 2. Streaming Processing

Spark Structured Streaming moves events through the three layers. The Gold layer contains:

```text
lake/gold/
├── hourly_metrics/
├── product_metrics/
└── user_metrics/
```

### 3. PostgreSQL Serving

Gold datasets are published to `gold_hourly_metrics`, `gold_product_metrics` and `gold_user_metrics`. The serving scripts use upserts, so new keys are inserted and matching keys are updated.

### 4. Snowflake Integration

```mermaid
flowchart TD
    A[Check Gold datasets] --> B[Check Spark Worker]
    B --> C[Export Parquet files]
    C --> D[Validate export files]
    D --> E[Upload to internal stage]
    E --> F[Load temporary tables]
    F --> V{Records valid?}
    V -- Yes --> T[Refresh all RAW tables<br/>in one transaction]
    V -- No --> X[Fail and keep existing RAW data]
```

```text
ECOMMERCE_DB
└── RAW
    ├── RAW_HOURLY_METRICS
    ├── RAW_PRODUCT_METRICS
    └── RAW_USER_METRICS
```

Data is validated in temporary tables before the permanent tables are replaced. The three datasets are refreshed together.

### 5. Analytics with dbt

There are two independent dbt projects with separate configurations and connections. Both use staging, intermediate and mart layers. The Snowflake project contains 9 models.

```mermaid
flowchart LR
    subgraph RAW
        R1[RAW_HOURLY_METRICS]
        R2[RAW_PRODUCT_METRICS]
        R3[RAW_USER_METRICS]
    end
    subgraph Staging
        S1[Hourly]
        S2[Product]
        S3[User]
    end
    subgraph Intermediate
        I1[Hourly]
        I2[Product]
        I3[User]
    end
    subgraph Marts
        M1[Hourly mart]
        M2[Product mart]
        M3[User mart]
    end
    R1 --> S1 --> I1 --> M1
    R2 --> S2 --> I2 --> M2
    R3 --> S3 --> I3 --> M3
```

### 6. Airflow Orchestration

#### PostgreSQL DAG: `ecommerce_pipeline`

```mermaid
flowchart LR
    a[run_gold] --> b[check_or_create_tables] --> c[run_serving] --> d[run_dbt] --> e[test_dbt]
```

| Task | Responsibility |
|---|---|
| `run_gold` | Checks that the three Gold datasets are available |
| `check_or_create_tables` | Creates serving tables if necessary |
| `run_serving` | Publishes Gold metrics to PostgreSQL |
| `run_dbt` | Builds the PostgreSQL dbt models |
| `test_dbt` | Runs the PostgreSQL dbt tests |

It runs hourly:

```python
schedule="0 * * * *"
catchup=False
max_active_runs=1
```

These settings prevent historical backfill runs and overlapping active runs.

#### Snowflake DAG: `snowflake_export_pipeline`

```mermaid
flowchart TD
    t1[check_gold_datasets] --> t2[check_spark_worker] --> t3[run_spark_export] --> t4[validate_snowflake_exports]
    t4 --> t5[load_data_into_snowflake] --> t6[run_dbt_models] --> t7[test_dbt_models] --> t8[generate_dbt_docs]
```

| Task | Responsibility |
|---|---|
| `check_gold_datasets` | Validates Gold dataset availability |
| `check_spark_worker` | Checks worker availability and minimum resources |
| `run_spark_export` | Exports Gold datasets as Parquet |
| `validate_snowflake_exports` | Validates the exported files |
| `load_data_into_snowflake` | Loads the Snowflake RAW tables |
| `run_dbt_models` | Builds the Snowflake dbt models |
| `test_dbt_models` | Runs the dbt tests |
| `generate_dbt_docs` | Generates documentation artifacts |

It is triggered manually during development (`schedule=None`).

## Data Quality

```mermaid
flowchart LR
    A[Gold datasets exist] --> B[Worker resources sufficient] --> C[Parquet files valid and non-empty]
    C --> D[Temporary table counts checked] --> E[RAW counts verified before commit] --> F[dbt tests]
```

| dbt Project | Passing Tests |
|---|---:|
| PostgreSQL | 54 |
| Snowflake | 131 |
| **Total** | **185** |

Latest recorded Snowflake run:

```text
PASS=131 WARN=0 ERROR=0 SKIP=0 TOTAL=131
```

These results reflect validation runs and do not guarantee that future datasets will pass.

## dbt Documentation

The last task of the Snowflake DAG runs `dbt docs generate --target dev`. Output is stored in `dbt_snowflake/target/`:

| File | Purpose |
|---|---|
| `index.html` | Interactive documentation interface |
| `manifest.json` | Models and dependencies |
| `catalog.json` | Database and column metadata |
| `run_results.json` | Latest execution results |

Serve it with:

```bash
docker compose exec dbt-snowflake dbt docs serve --host 0.0.0.0
```

To open it from the host, the container port must also be exposed and mapped.

## Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Docker Compose), with enough CPU and memory
- Git
- For Snowflake: an account, warehouse, database, schemas, role, and a service user with RSA key-pair authentication

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/<your-repo>.git
cd <your-repo>
```

### 2. Configure environment variables

```bash
cp .env.example .env              # Linux / macOS
```

```powershell
Copy-Item .env.example .env       # Windows PowerShell
```

Set PostgreSQL credentials, Airflow credentials, service ports, Spark resources and Snowflake settings. Never commit `.env`, passwords or private keys.

#### Spark Resource Allocation

Five streaming applications run concurrently: Bronze, Silver, Gold Hourly, Gold Product and Gold User.

```mermaid
flowchart TD
    W[Spark Worker<br/>6 cores, 6 GB] --> A[Bronze<br/>1 core]
    W --> B[Silver<br/>1 core]
    W --> C[Gold Hourly<br/>1 core]
    W --> D[Gold Product<br/>1 core]
    W --> E[Gold User<br/>1 core]
    W --> F[Batch jobs<br/>1 core]
```

Adjust these values in `.env` to match your machine.

### 3. Configure Snowflake authentication

```text
secrets/
└── snowflake/
    ├── rsa_key.p8
    └── rsa_key.pub
```

Add the public key to the Snowflake service user. The private key is mounted read-only into the relevant container and must never be committed.

### 4. Validate and build

```bash
docker compose config --quiet
docker compose up -d --build
```

The `kafka-init` service waits for Kafka and creates `ecommerce_events` if needed. SQL in `sql/serving` is mounted into `/docker-entrypoint-initdb.d/` and runs when PostgreSQL initializes an empty data directory. For existing databases, the PostgreSQL DAG creates missing tables.

### 5. Start services in order

```mermaid
flowchart LR
    A[Postgres, ZooKeeper, Kafka] --> B[kafka-init] --> C[Spark cluster] --> D[Streaming apps] --> E[Producer] --> F[dbt] --> G[Airflow]
```

```bash
docker compose up -d postgres zookeeper kafka
docker compose up kafka-init
docker compose up -d spark spark-worker spark-job
docker compose up -d bronze-stream silver-stream gold-hourly gold-product gold-user
docker compose up -d ingestion
docker compose up -d dbt dbt-snowflake
docker compose up -d airflow-init airflow-webserver airflow-scheduler
docker compose up -d pgadmin      # optional
```

### 6. Check the services

```bash
docker compose ps
docker compose logs --tail=100
docker compose logs --tail=50 kafka-init ingestion
docker exec kafka kafka-topics --bootstrap-server kafka:9092 --list
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic ecommerce_events
```

Confirm that events are produced and the Bronze, Silver and Gold datasets are being written.

## Running the Pipelines

**PostgreSQL:** Airflow runs `ecommerce_pipeline` hourly once enabled. To run it manually, open Airflow, unpause the DAG, trigger it and confirm all five tasks succeed in the Graph view.

**Snowflake:** Make sure the Airflow Scheduler, Spark Master, Spark Worker, Spark Job and dbt-Snowflake containers are running. Trigger `snowflake_export_pipeline` and confirm all eight tasks succeed.

## Accessing the Interfaces

| Service | Address |
|---|---|
| Spark Master UI | http://localhost:8080 |
| pgAdmin | http://localhost:5050 |
| PostgreSQL dbt docs | http://localhost:8081 |
| Airflow | http://localhost:8082 |

Snowflake is accessed through its web interface. Use the credentials in `.env`.

## Data Validation

### PostgreSQL serving tables

```bash
docker exec postgres psql -U data_user -d ecommerce -c "\dt gold_*"
```

Replace the user and database if your `.env` differs.

### Gold datasets

Check for Parquet files under `lake/gold/hourly_metrics/`, `product_metrics/` and `user_metrics/`.

### Snowflake RAW tables

```sql
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_HOURLY_METRICS;
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_PRODUCT_METRICS;
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_USER_METRICS;
```

### dbt models

```bash
docker compose exec dbt-snowflake dbt ls --resource-type model
docker compose exec dbt-snowflake dbt run --target dev
docker compose exec dbt-snowflake dbt test --target dev
docker compose exec dbt-snowflake dbt docs generate --target dev
```

## Configuration and Persistence

- The data lake is mounted at `/lake`; Airflow uses the same mount for validation.
- PostgreSQL, Kafka and ZooKeeper data persist in Docker volumes.
- The local `lake/` directory stores Parquet datasets and Spark checkpoints.
- Snowflake credentials are mounted read-only.

```bash
docker compose down      # normal shutdown
docker compose up -d     # restart
```

> **Warning:** `docker compose down -v` removes volumes and can delete persisted data.

## Troubleshooting

| Problem | What to check |
|---|---|
| Kafka topic missing | `docker compose ps kafka`, `docker compose logs kafka-init` |
| Gold datasets missing | `docker compose logs --tail=100 bronze-stream silver-stream gold-hourly gold-product gold-user` |
| Serving tables missing | `docker compose logs --tail=100 postgres`, `docker exec postgres ls -l /docker-entrypoint-initdb.d/`, or trigger the PostgreSQL DAG |
| Airflow task fails | `docker compose logs --tail=100 airflow-scheduler` and the task log in the UI |
| Spark Worker unavailable | `docker compose ps spark-worker`, then `docker compose start spark-worker` |
| Snowflake load fails | `docker compose logs --tail=100 dbt-snowflake`; verify connection, key permissions and role privileges |
| dbt tests fail | Logs of `run_dbt_models` and `test_dbt_models`; verify profile, connection and RAW data |

## Dashboards

- [Snowflake dashboard](./dashboards/snowflake/README.md)
- [Power BI dashboard (in progress)](./dashboards/powerBI/README.md)

## Developer Command Reference

<details>
<summary>Kafka</summary>

```bash
docker exec kafka kafka-topics --create --topic ecommerce_events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic ecommerce_events --from-beginning
```
</details>

<details>
<summary>Manual Spark streaming jobs</summary>

Replace `<job>` with `bronze_stream`, `silver_stream`, `hourly_metrics`, `product_metrics` or `user_metrics`.

```bash
docker exec spark-job /opt/spark/bin/spark-submit --master spark://spark:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/spark/jobs/<job>.py
```
</details>

<details>
<summary>Serving layer</summary>

```bash
docker exec -i postgres psql -U data_user -d ecommerce < sql/serving/create_gold_tables.sql
docker exec -it spark-job python3 /opt/spark/jobs/serving/publish_hourly_metrics.py
docker exec -it spark-job python3 /opt/spark/jobs/serving/publish_product_metrics.py
docker exec -it spark-job python3 /opt/spark/jobs/serving/publish_user_metrics.py
```

PowerShell, for table creation:

```powershell
Get-Content sql/serving/create_gold_tables.sql | docker exec -i postgres psql -U data_user -d ecommerce
```
</details>

<details>
<summary>Tests</summary>

```bash
docker exec -it spark-job pytest -v /opt/spark/tests/unit
docker exec -it spark-job python3 /opt/spark/tests/integration/test_jdbc_connection.py
docker exec -it spark-job python3 /opt/spark/tests/integration/test_jdbc_upsert.py
```
</details>

<details>
<summary>dbt (PostgreSQL)</summary>

```bash
docker exec -it dbt dbt --version
docker exec -it dbt dbt debug
docker exec -it dbt dbt parse
docker exec -it dbt dbt ls
docker exec -it dbt dbt run --select "+model_name"
docker exec -it dbt dbt test --select model_name
docker exec -it dbt dbt docs generate
docker exec -it dbt dbt docs serve --host 0.0.0.0 --port 8080
```
</details>

## Roadmap

**Completed**

- [x] Infrastructure, Kafka ingestion and streaming containers
- [x] Bronze, Silver and Gold layers with unit tests
- [x] PostgreSQL serving layer with unit and integration tests
- [x] dbt models, tests and documentation
- [x] Airflow DAGs
- [x] Streamlit dashboard

**Planned**

- [ ] Power BI, Metabase and Grafana dashboards
- [ ] Final documentation and repository cleanup
- [ ] Better Spark capacity management
- [ ] Data freshness checks and late-event handling
- [ ] Monitoring, alerting and failure notifications
- [ ] CI/CD
- [ ] Cloud deployment

## Author

**<Your Name>** · [GitHub](https://github.com/<your-username>)

## Acknowledgements

Based on [data-engineering-ecommerce](https://github.com/absonkab/data-engineering-ecommerce) by Yacouba Abass KABORE.
