# Retail360 — End-to-End Retail Analytics Pipeline

Complete ETL pipeline for Indonesian retail data analysis, built with **Airflow**, **Spark**, **MinIO**, **PostgreSQL**, and **Metabase**.

## Architecture Diagram

```mermaid
flowchart LR
    subgraph Generate
        A["🎲 Mock Data Generator<br/>(Python + Faker)"]
    end

    subgraph Bronze["Bronze Layer"]
        B["🪣 MinIO Data Lake<br/>CSV + NDJSON"]
    end

    subgraph Silver["Silver Layer"]
        C["⚡ Spark Transformation<br/>Cleansing + Enrichment → Parquet"]
    end

    subgraph Gold["Gold Layer"]
        D["⚡ Spark Aggregation<br/>Business Metrics"]
    end

    subgraph Serving
        E[("🐘 PostgreSQL<br/>Data Mart")]
        F["📊 Metabase<br/>Dashboard"]
    end

    subgraph Orchestration
        G["🔄 Apache Airflow"]
    end

    A -->|"customers.csv<br/>transactions.json"| B
    B -->|"S3A Read"| C
    C -->|"enriched_sales.parquet"| D
    D -->|"JDBC Write"| E
    E -->|"SQL Query"| F
    G -.->|"Orchestrates"| A
    G -.->|"Orchestrates"| B
    G -.->|"Orchestrates"| C
    G -.->|"Orchestrates"| D
```

### Data Flow

| Step | Component | Input | Output | Format |
|------|-----------|-------|--------|--------|
| 1 | Generator | — | customers, transactions | CSV, NDJSON |
| 2 | Ingestion | Local files | MinIO `lake/bronze/` | CSV, NDJSON |
| 3 | Silver Transform | Bronze data | MinIO `lake/silver/` | Parquet |
| 4 | Gold Aggregation | Silver data | PostgreSQL Data Mart | Tables |
| 5 | Dashboard | Data Mart | Visualization | Metabase |

---

## How to Run

### Prerequisites

- **Docker** & **Docker Compose** (v2+)
- Minimum 4GB RAM available for Docker

### Step-by-Step

```bash
# 1. Clone repository
git clone <repo-url>
cd retail360

# 2. Setup environment file
cp .env.example .env
# Edit .env to change credentials (username, password, secret key, etc.)

# 3. Build and run all services
docker compose up -d --build

# 4. Wait for all services to be healthy (~1-2 minutes)
docker compose ps
# Ensure postgres, postgres-datamart, minio, spark-master, airflow-webserver = running

# 5. Access Airflow UI
# Open http://localhost:8081
# Login with AIRFLOW_USERNAME / AIRFLOW_PASSWORD from .env

# 6. Trigger pipeline
# In Airflow UI, enable the DAG "retail360_end_to_end_pipeline"
# Click the ▶ Trigger DAG button

# 7. Access Dashboard
# Open http://localhost:3000 (Metabase)
# Initial setup for Metabase, then add database connection:
#   - Type: PostgreSQL
#   - Host: postgres-datamart
#   - Port: 5432
#   - Database: datamart (match DATAMART_DB in .env)
#   - User/Password: match POSTGRES_USER / POSTGRES_PASSWORD in .env
```

### Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8081 | `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD` from `.env` |
| MinIO Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| Spark Master UI | http://localhost:8080 | — |
| Metabase | http://localhost:3000 | Setup on first run |
| Postgres (Airflow) | localhost:5432 | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |
| Postgres (Data Mart) | localhost:5433 | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

### Cleanup

```bash
# Stop all services
docker compose down

# Stop and remove all data (volumes)
docker compose down -v
```

---

## Decision Log

### 1. Partitioning Strategy: Full Refresh (Overwrite)

**Decision**: Silver and Gold layers use `mode="overwrite"` — meaning all data is rewritten every time the pipeline runs.

**Reasoning**:
- Current dataset is relatively small (1,000 transactions), so full refresh is fast and simple.
- Ensures **idempotency** — running the pipeline multiple times produces the same output.
- Avoids data duplication issues that often occur with append strategies.
- For production scale, strategy can be changed to **partition by date** (`partitionBy("date")`) to only process new data.

**Alternatives Considered**:
- **Append mode**: Risk of duplicate data if pipeline is retried.
- **Partition by date + merge**: More complex but efficient for large data (> 1M rows).

### 2. Dirty Data Handling

**Strategy**: Inject 5% dirty data in Generator, clean in Silver layer.

**Types of injected dirty data**:

| Type | Example | Handling in Silver |
|------|---------|-------------------|
| Negative amount | `amount: -50000` | `filter(col("amount") > 0)` |
| Null user_id | `user_id: null` | `filter(col("user_id").isNotNull())` |
| Future timestamp | `2027-01-01T00:00:00` | `filter(col("timestamp") <= current_timestamp())` |
| Unmatched customer | `user_id` not in `customers.csv` | `fillna` → "Unknown Customer", "Unknown City", "Unknown Country" |

**Flow**:
```
Generator (5% dirty) → Bronze (raw, as-is) → Silver (cleaned + enriched) → Gold (aggregated)
```

Bronze layer stores data as-is (without modification) as an **audit trail**. Cleaning and enrichment are done in Silver layer. Left join is used so all valid transactions are recorded, with nulls from unmatched customers filled with "Unknown" default values.

### 3. Database Separation

**Decision**: Data mart uses a separate PostgreSQL instance (`postgres-datamart` on port 5433) from Airflow metadata (`postgres` on port 5432).

**Reasoning**:
- **Isolation**: Airflow metadata and analytic data do not interfere with each other.
- **Security**: Can grant data mart access to Metabase without exposing Airflow metadata.
- **Scalability**: Data mart can be scaled or replaced (e.g., to ClickHouse) without affecting Airflow.

### 4. Cross-Architecture Support

**Decision**: Use symlink (`ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk`) in Dockerfile as a replacement for hardcoded ARM64 paths.

**Reasoning**:
- Base images `apache/airflow` and `apache/spark` already support multi-arch.
- The only architecture issue is the JDK path which differs per architecture (`java-17-openjdk-arm64` vs `java-17-openjdk-amd64`).
- Symlink solves this elegantly without build args or conditional logic.

---

## Project Structure

```
retail360/
├── dags/                           # Airflow DAG definitions
│   └── retail360_pipeline.py       # Main ETL pipeline DAG
├── data/                           # Generated mock data (git-ignored)
├── docker/
│   ├── airflow/Dockerfile          # Airflow + Java + Spark client
│   └── spark/Dockerfile            # Spark master/worker
├── generator/
│   └── generate_mock_data.py       # Indonesia-focused mock data generator
├── screenshots/                    # Evidence of the working Dashboard and Airflow DAG success
├── src/
│   ├── ingestion/
│   │   └── upload_to_minio.py      # Bronze layer: upload to MinIO
│   └── spark/
│       ├── transformation_silver.py # Silver layer: cleansing + enrichment
│       └── aggregation_gold.py     # Gold layer: business metrics → Postgres
├── docker-compose.yml              # Full stack orchestration
├── .env.example                    # Environment template (includes all credentials)
├── requirements.txt                # Python dependencies
└── README.md                       # This file
```
