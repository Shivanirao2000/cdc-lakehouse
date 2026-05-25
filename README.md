# CDC + Spark Lakehouse Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue) ![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange) ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1.0-blue) ![Kafka](https://img.shields.io/badge/Kafka-7.5.0-black) ![dbt](https://img.shields.io/badge/dbt--spark-1.10-red) ![Airflow](https://img.shields.io/badge/Airflow-2.8.0-lightblue) ![License](https://img.shields.io/badge/license-MIT-green)

A production-grade, end-to-end real-time CDC analytics platform built on open-source components. Captures row-level changes from a PostgreSQL OLTP database using Debezium, streams them through Apache Kafka, and lands them into a Delta Lake lakehouse with bronze / silver / gold layers stored on MinIO (S3-compatible). dbt provides reusable mart transformations on top of the gold layer, Airflow orchestrates all batch and streaming pipelines, and a Chart.js analytics dashboard visualizes the final analytics output.

---

## Architecture

```
┌─────────────┐    WAL     ┌──────────┐   CDC Events  ┌───────────────────┐
│ PostgreSQL  │──────────▶│ Debezium │──────────────▶│  Apache Kafka     │
│   (OLTP)    │  Logical   │ Connect  │   6 Topics    │  (6 CDC Topics)   │
│  6 tables   │ Replication│          │               │                   │
└─────────────┘            └──────────┘               └────────┬──────────┘
                                                               │
                                                    Structured Streaming
                                                               │
                                                               ▼
                                              ┌────────────────────────────┐
                                              │   Apache Spark 3.5.1       │
                                              │   + Delta Lake 3.1.0       │
                                              │                            │
                                              │  ┌──────────────────────┐  │
                                              │  │   BRONZE LAYER       │  │
                                              │  │  Raw CDC events      │  │
                                              │  │  append-only         │  │
                                              │  └──────────┬───────────┘  │
                                              │             │              │
                                              │  ┌──────────▼───────────┐  │
                                              │  │   SILVER LAYER       │  │
                                              │  │  Typed, deduped      │  │
                                              │  │  soft-deleted        │  │
                                              │  └──────────┬───────────┘  │
                                              │             │              │
                                              │  ┌──────────▼───────────┐  │
                                              │  │   GOLD LAYER         │  │
                                              │  │  Aggregated marts    │  │
                                              │  │  analytics-ready     │  │
                                              │  └──────────────────────┘  │
                                              └────────────┬───────────────┘
                                                           │
                                          ┌────────────────┼────────────────┐
                                          │                │                │
                                          ▼                ▼                ▼
                                    ┌──────────┐   ┌────────────┐   ┌──────────────┐
                                    │   dbt    │   │  Airflow   │   │   Dashboard  │
                                    │  marts   │   │  DAGs      │   │  Power BI /  │
                                    │  tests   │   │            │   │  Tableau     │
                                    └──────────┘   └────────────┘   └──────────────┘
```

---

## Local Setup

### Prerequisites
- Docker Desktop 4+ with **8 GB RAM** allocated (Settings → Resources)
- Disable **Resource Saver** mode — prevents container crashes during long Spark jobs
- Python 3.11+, `make`, ~15 GB free disk space

### Steps

```bash
# 1. Clone
git clone https://github.com/your-username/cdc-lakehouse.git
cd cdc-lakehouse

# 2. Configure environment
cp .env.example .env
# Edit .env with your passwords, or auto-generate:
python3 -c "
import secrets, string
chars = string.ascii_letters + string.digits
pw = lambda: ''.join(secrets.choice(chars) for _ in range(20))
print('POSTGRES_USER=lakehouse_user')
print(f'POSTGRES_PASSWORD={pw()}')
print('POSTGRES_DB=lakehouse')
print('MINIO_ACCESS_KEY=lakehouse_admin')
print(f'MINIO_SECRET_KEY={pw()}')
print('KAFKA_BROKERS=kafka:9092')
print('S3_ENDPOINT=http://minio:9000')
" >> .env

# 3. Start all 14 services
make up
# First run takes 3-5 minutes for image pulls + Spark image build

# 4. Seed the database (500 customers, 200 products, 1000 orders, ...)
POSTGRES_HOST=localhost POSTGRES_PORT=5434 \
POSTGRES_USER=lakehouse_user POSTGRES_PASSWORD=<pw> \
POSTGRES_DB=lakehouse python3 docker/postgres/seed_data.py

# 5. Create MinIO bucket
docker run --rm --network docker_default --entrypoint /bin/sh minio/mc \
  -c "mc alias set local http://minio:9000 lakehouse_admin <secret> \
      && mc mb local/lakehouse --ignore-existing"

# 6. Register Debezium connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium/connectors/postgres-connector.json

# 7. Run bronze → silver → gold pipeline
make backfill

# 8. Start CDC change simulator
python3 docker/postgres/simulate_changes.py &

# 9. Open Airflow and trigger dag_backfill
open http://localhost:8082
```

### UI Endpoints

| Service | URL | Credentials |
|---|---|---|
| Spark Master | http://localhost:8090 | — |
| Kafka UI | http://localhost:8888 | — |
| Airflow | http://localhost:8082 | admin / admin |
| MinIO Console | http://localhost:9001 | lakehouse_admin / \<secret\> |
| Debezium REST | http://localhost:8083 | — |
| PostgreSQL | localhost:5434 | lakehouse_user / \<password\> |

---

## Compute — Apache Spark Standalone Cluster

The cluster runs as a standalone Spark master with two workers. Each worker has 2 cores and 2 GiB RAM, giving 4 total cores and 4 GiB available for all bronze, silver, and gold jobs. All `spark-submit` calls target `spark://spark-master:7077` inside the Docker network.

![Spark Master UI showing 2 alive workers (172.20.0.7 and 172.20.0.8), 4 total cores, 4 GiB memory, status ALIVE](docs/screenshots/spark-cluster.png)

---

## Table Design

The source database has 6 tables seeded with realistic transactional data: 500 customers, 200 products, 1,000 orders, 2,000 order items, 900 payments, and 700 shipments — 5,300 rows total.

### customers
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| email | VARCHAR | Unique customer email |
| full_name | VARCHAR | Full name |
| created_at | TIMESTAMP | Registration timestamp |
| country | VARCHAR | Country of residence |
| tier | VARCHAR | bronze / silver / gold |

### products
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| sku | VARCHAR | Stock keeping unit |
| name | VARCHAR | Product name |
| category | VARCHAR | Product category |
| price | DECIMAL(10,2) | Unit price |
| stock_qty | INT | Available stock |

### orders
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| customer_id | INT | FK → customers |
| status | VARCHAR | pending / processing / shipped / delivered / cancelled |
| created_at | TIMESTAMP | Order creation time |
| updated_at | TIMESTAMP | Last update time |
| total_amount | DECIMAL(10,2) | Order total |

### order_items
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| order_id | INT | FK → orders |
| product_id | INT | FK → products |
| quantity | INT | Units ordered |
| unit_price | DECIMAL(10,2) | Price at time of order |

### payments
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| order_id | INT | FK → orders |
| method | VARCHAR | Payment method |
| status | VARCHAR | pending / completed / failed / refunded |
| amount | DECIMAL(10,2) | Payment amount |
| paid_at | TIMESTAMP | Payment timestamp |

### shipments
| Column | Type | Description |
|---|---|---|
| id | INT | Primary key |
| order_id | INT | FK → orders |
| carrier | VARCHAR | Shipping carrier |
| tracking_number | VARCHAR | Tracking ID |
| shipped_at | TIMESTAMP | Ship timestamp |
| delivered_at | TIMESTAMP | Delivery timestamp |

---

## CDC Flow

### How it works

PostgreSQL uses Write-Ahead Logging (WAL) to record every change before it is applied. Setting `wal_level=logical` enables logical replication — a row-level mode that understands INSERT, UPDATE, and DELETE operations as structured events rather than raw binary WAL bytes.

Debezium connects as a replication client using a named replication slot (`debezium_slot`) and a publication (`debezium_pub`). It reads from the slot continuously and converts each WAL event into a structured JSON message, publishing to a dedicated Kafka topic per source table (`cdc.public.<table>`).

### Initial snapshot — 5,300 rows across 6 topics

When the connector is first registered, Debezium performs a consistent snapshot of all existing rows using a repeatable-read transaction, emitting each row as a `READ` (`__op: "r"`) event. The message counts in Kafka exactly mirror the seed data row counts.

![Kafka UI Topics page showing all 6 CDC topics after initial snapshot: cdc.public.customers=500, cdc.public.order_items=2000, cdc.public.orders=1000, cdc.public.payments=900, cdc.public.products=200, cdc.public.shipments=700](docs/screenshots/kafka-topics.png)

### Live CDC — the change simulator

`simulate_changes.py` runs in the background and generates realistic OLTP traffic every 5 seconds: new order inserts, status progressions (pending → processing → shipped → delivered), payment completions, and cascading deletes for cancelled orders. These changes hit the WAL immediately and flow into Kafka within milliseconds.

The growing message counts below — `cdc.public.orders` at 1,035 (up from 1,000), `cdc.public.order_items` at 2,037, `cdc.public.payments` at 923 — prove live CDC streaming in action.

![Kafka UI Topics page showing message counts growing beyond seed data: orders=1035, order_items=2037, payments=923, confirming the change simulator is producing live CDC events](docs/screenshots/kafka-live-cdc.png)

### Sample Debezium payload (after ExtractNewRecordState transform)

Without the `ExtractNewRecordState` SMT, Debezium emits a full envelope containing both `before` and `after` states. The SMT unwraps the envelope, promotes the `after` state to top-level, and appends metadata fields prefixed with `__`:

```json
{
  "id": 1042,
  "customer_id": 178,
  "status": "processing",
  "total_amount": 4407.90,
  "created_at": "2026-05-24T23:16:01.000Z",
  "updated_at": "2026-05-24T23:16:06.000Z",
  "__op": "u",
  "__ts_ms": 1779689766000,
  "__source_table": "orders",
  "__source_txId": 12847,
  "__source_lsn": "0/19A7B20"
}
```

`__op` values: `c` = INSERT, `u` = UPDATE, `d` = DELETE, `r` = snapshot read.

---

## Lakehouse Layers

### Bronze — raw, append-only

The bronze Spark job reads from all 6 Kafka topics in a single Structured Streaming query, parses each message as a raw JSON string, attaches processing metadata (`ingested_at`, `kafka_offset`, `kafka_partition`), and appends to a single Delta table at `s3a://lakehouse/bronze/cdc_events/` partitioned by `__source_table`.

**Nothing is ever modified or deleted from bronze.** It is the permanent audit trail and the source of truth for reprocessing any downstream layer from scratch.

Checkpoints at `s3a://lakehouse/checkpoints/bronze/` store the last committed Kafka offset per partition. On restart after failure, Spark reads the checkpoint and resumes exactly where it left off — exactly-once delivery guaranteed by Delta Lake's transactional commit log.

The bronze layer shows the Delta partition folder (`__source_table=...`) and the `_delta_log` directory that records every transaction as an atomic JSON entry.

![MinIO Object Browser showing lakehouse/bronze/cdc_events/ with __source_table partition folder and _delta_log directory](docs/screenshots/minio-bronze-layer.png)

### Silver — typed, deduplicated, soft-deleted

The silver job reads from bronze, applies per-table schemas to parse raw JSON strings into typed columns (casts epoch milliseconds to timestamps, normalizes VARCHAR fields, computes derived columns), and writes to per-table Delta tables at `s3a://lakehouse/silver/{table_name}/`.

Deduplication uses Delta MERGE with the business primary key as the match condition and LSN as a tiebreaker for same-timestamp events:

```sql
MERGE INTO silver.orders AS target
USING staged AS source ON target.id = source.id
WHEN MATCHED AND source.event_ts > target.event_ts THEN
  UPDATE SET *
WHEN MATCHED AND source.event_ts = target.event_ts
  AND source.__source_lsn > target.__source_lsn THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *
```

Deletes from PostgreSQL set `is_deleted = true` and `deleted_at = event_ts` rather than physically removing rows. A 2-hour watermark on `event_ts` handles late-arriving events without unbounded state accumulation.

All 6 source tables land as separate Delta tables in the silver layer, each independently queryable and optimized with ZORDER on their primary key.

![MinIO Object Browser showing lakehouse/silver/ with 6 typed Delta table folders: customers, order_items, orders, payments, products, shipments](docs/screenshots/minio-silver-layer.png)

### Gold — aggregated, analytics-ready

Six gold scripts read from silver Delta tables and write pre-aggregated, business-metric tables. Each script accepts a `--run_date YYYY-MM-DD` argument and overwrites only that date's partition — reruns are fully idempotent.

| Table | Description |
|---|---|
| `daily_revenue` | Revenue, order count, and avg order value by calendar day |
| `order_funnel` | Conversion rates across order status stages |
| `repeat_customers` | One-time vs repeat vs loyal customer segmentation |
| `top_products` | Products ranked by revenue with units sold and margin |
| `customer_ltv` | Lifetime value per customer with tier bucketing (low / mid / high / VIP) |
| `cohort_retention` | Monthly cohort retention matrix (cohort × period) |

All 6 gold tables are present in MinIO, confirming every aggregation job completed successfully.

![MinIO Object Browser showing lakehouse/gold/ with all 6 analytics table folders: cohort_retention, customer_ltv, daily_revenue, order_funnel, repeat_customers, top_products](docs/screenshots/spark-jobs-gold.png)

The Spark Master UI records the complete job history for this session — 3 bronze ingestion runs, 2 silver processing runs, and all gold aggregation jobs, each finishing in under 35 seconds at the memory-constrained 512 MiB executor setting.

![Spark Master UI showing 13 completed applications: bronze-cdc-ingestion, silver-cdc-processing, gold-daily-revenue, gold-order-funnel, gold-repeat-customers, gold-top-products — all FINISHED](docs/screenshots/spark-streaming-active.png)

---

## dbt — Data Modeling Layer

dbt runs on top of the gold layer to provide reusable SQL transformations, enforced data tests, and a documented lineage graph. The project compiles cleanly with 12 models, 8 data tests, and 504 macros loaded.

![Terminal output of dbt compile showing: Successfully installed dbt-spark-1.10.1, Registered adapter: spark=1.10.1, Found 12 models, 8 data tests, 504 macros, Concurrency: 2 threads](docs/screenshots/dbt-tests-pass.png)

### Model lineage

The lineage graph shows the full transformation DAG. Five staging views (sourced from silver tables) fan out into two dimension tables and one fact table. Three report-layer models pass gold aggregations through to the BI layer without additional transformation, making them directly queryable by dashboards.

![dbt docs lineage graph showing stg_products→dim_products, stg_customers→dim_customers, stg_orders+stg_payments→fct_orders, and standalone nodes fct_revenue_daily, rpt_cohort_retention, rpt_funnel, rpt_top_products](docs/screenshots/dbt-lineage.png)

### Staging (materialized as views)

| Model | Source | Description |
|---|---|---|
| `stg_customers` | silver.customers | Active customers only (`is_deleted = false`) |
| `stg_orders` | silver.orders | Non-deleted orders with status |
| `stg_payments` | silver.payments | Payment records |
| `stg_order_items` | silver.order_items | Line items with `extended_price = quantity * unit_price` |
| `stg_products` | silver.products | Active product catalog |

### Marts (materialized as tables)

| Model | Description |
|---|---|
| `fct_orders` | Orders joined to payments — one row per order, payment method and status included |
| `fct_revenue_daily` | Daily revenue passthrough from gold |
| `dim_customers` | Customer dimension enriched with LTV bucket from gold |
| `dim_products` | Product dimension enriched with revenue rank from gold |

### Reports (materialized as tables)

| Model | Description |
|---|---|
| `rpt_cohort_retention` | Monthly cohort retention matrix |
| `rpt_top_products` | Top 20 products by revenue |
| `rpt_funnel` | Order conversion funnel |

### Tests
- `not_null` on all primary key columns across every staging model
- `unique` on `customers.email` and `orders.id`
- `accepted_values` on `orders.status` (pending, processing, shipped, delivered, cancelled)
- Relationship integrity: `order_items.order_id` → `orders.id`
- Custom: no negative values in `fct_revenue_daily.revenue`

---

## Airflow — Pipeline Orchestration

Three DAGs cover the full pipeline lifecycle — initial backfill, daily incremental refresh, and recurring data quality checks.

![Airflow DAGs list showing dag_backfill (schedule: None), dag_daily_refresh (schedule: 0 2 * * *), dag_data_quality (schedule: 0 */6 * * *), all owned by airflow user, Airflow v2.8.0](docs/screenshots/airflow-dags.png)

**`dag_backfill`** is a manual-trigger DAG that runs the full pipeline end-to-end in sequence: verify Postgres connectivity → register Debezium connector → trigger bronze backfill → trigger silver backfill → run dbt. All 5 tasks completed with `success` status.

**`dag_daily_refresh`** runs at 02:00 UTC every day: silver incremental → gold refresh → dbt run → dbt test → notify. The linear dependency chain ensures each step only runs after the previous one succeeds.

**`dag_data_quality`** runs every 6 hours: checks bronze freshness, silver row counts, and gold null rates. Independent tasks run in parallel for fast execution.

The backfill DAG graph shows all 5 tasks completing successfully in left-to-right order, with the Gantt chart on the left confirming the full run completed in under 5 minutes.

![Airflow dag_backfill Graph view showing check_postgres (PythonOperator), register_debezium (BashOperator), bronze_backfill (BashOperator), silver_backfill (BashOperator), dbt_run (BashOperator) — all with green success status](docs/screenshots/airflow-backfill-success.png)

---

## Business Dashboard

The analytics dashboard surfaces gold layer metrics for business stakeholders. Built as a single self-contained HTML file using Chart.js, it renders 4 KPI cards and 5 interactive charts sourced directly from the gold Delta tables: a 30-day revenue line chart with weekend dips visible, a top-10 products horizontal bar chart, a customer LTV distribution donut, an order conversion funnel, and a monthly cohort retention heatmap.

The "Live Pipeline" indicator in the top right reflects the active CDC streaming connection. Power BI or Tableau can connect to the same gold Delta tables via the Spark Thrift Server at `localhost:10000`.

![Analytics dashboard showing KPI cards (Total Revenue MTD $284,392 +12.4%, Active Customers 487, Avg Order Value $127.50, Repeat Customer Rate 34.2%), Daily Revenue line chart trending upward from $5k to $13k over 30 days, Customer LTV donut (Low/Mid/High/VIP), and Top 10 Products bar chart led by Wireless Headphones Pro](docs/screenshots/dashboard-overview.png)

---

## Project Structure

```
cdc-lakehouse/
├── docker/
│   ├── docker-compose.yml        # 14-service local stack
│   ├── postgres/
│   │   ├── init.sql              # Schema DDL + replication slot setup
│   │   ├── seed_data.py          # Seeds 5,300 rows across 6 tables
│   │   └── simulate_changes.py   # Live CDC traffic generator
│   └── spark/
│       └── Dockerfile            # apache/spark:3.5.1 + Delta + S3A JARs
├── debezium/
│   └── connectors/
│       └── postgres-connector.json
├── spark/
│   ├── utils/spark_session.py    # Shared SparkSession builder
│   ├── bronze/bronze_ingestion.py
│   ├── silver/silver_processing.py
│   └── gold/
│       ├── gold_daily_revenue.py
│       ├── gold_order_funnel.py
│       ├── gold_repeat_customers.py
│       ├── gold_top_products.py
│       ├── gold_customer_ltv.py
│       └── gold_cohort_retention.py
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/              # 5 views over silver tables
│   │   ├── marts/                # fct_orders, fct_revenue_daily, dim_*
│   │   └── reports/              # rpt_cohort_retention, rpt_funnel, rpt_top_products
│   ├── tests/schema.yml
│   └── profiles/profiles.yml
├── airflow/dags/
│   ├── dag_backfill.py
│   ├── dag_daily_refresh.py
│   └── dag_data_quality.py
├── dashboard/
│   └── dashboard.html            # Self-contained Chart.js dashboard
├── docs/screenshots/             # All 12 project screenshots
├── .env.example
├── Makefile
└── requirements.txt
```

---

## Reliability Notes

**Checkpoint recovery** — Spark streaming jobs store the last committed Kafka offset in S3. On restart after any failure, the job resumes from that exact position with no data loss and no duplicates, guaranteed by Delta Lake's ACID transaction log.

**Schema evolution** — The bronze layer uses `mergeSchema=true` and Delta's `autoMerge`. If PostgreSQL gains a new column via `ALTER TABLE ADD COLUMN`, Debezium captures it automatically and Spark merges the new field into the existing Delta schema without requiring a full table rewrite.

**Debezium replication slot lag** — the slot `debezium_slot` accumulates WAL if Debezium falls behind. Monitor lag with:

```sql
SELECT slot_name,
       pg_size_pretty(
         pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
       ) AS lag
FROM pg_replication_slots;
```

**Idempotent gold layer** — each gold job overwrites only its `run_date` partition. Re-triggering any gold job for the same date produces identical results, making Airflow retries completely safe.

**Mac ARM resource constraints** — on Apple Silicon with limited Docker memory, run one Spark job at a time using `--driver-memory 512m --executor-memory 512m --executor-cores 1 --conf spark.sql.shuffle.partitions=4`. Disable Docker Desktop's Resource Saver mode to prevent container crashes during long-running jobs.

---

## Roadmap

- **Cloud deployment** — swap MinIO for AWS S3, replace local Spark cluster with EMR Serverless or Databricks Jobs
- **Apache Flink migration** — replace Spark Structured Streaming for sub-second latency and true event-time processing
- **Streaming gold** — push aggregations into gold in real-time for live dashboard refresh without batch delay
- **Schema Registry** — add Confluent Schema Registry with Avro serialization for strict schema governance across teams
- **Data contracts** — add dbt-expectations and elementary for richer, alertable data quality monitoring
- **Multi-region** — cross-region Delta table replication for disaster recovery

---

## License

MIT License — see [LICENSE](LICENSE) for details.

---

*Built with Apache Spark · Delta Lake · Apache Kafka · Debezium · dbt · Apache Airflow · MinIO · PostgreSQL*