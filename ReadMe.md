# E-commerce Streaming Pipeline

Real-time e-commerce data pipeline: **Kafka → Snowflake → dbt → Power BI**, with a star-schema warehouse and automated data quality tests.

A Python producer simulates an online store's event stream (orders, payments, customer changes) and publishes it to Apache Kafka. A micro-batch consumer lands the events untouched in Snowflake's RAW layer. dbt then cleans, deduplicates, and models them into a star schema, and Power BI reads the finished tables. The data is intentionally messy (duplicates, nulls, late-arriving events) so the cleaning and testing logic has real problems to solve.

## Dashboard

![Dashboard](images/dashboard.png)
![Dashboard](images/dashboard2.png)

## Lineage

![dbt lineage graph](images/image.png)

## Architecture

```
Python producer (Faker)
        │  JSON events
        ▼
Kafka (KRaft, Docker) ── topics: orders · payments · customers
        │
        ▼
Python micro-batch consumer ── PUT to stage + COPY INTO
        │
        ▼
Snowflake  ECOM.RAW        (VARIANT + topic/partition/offset)
        │
        ▼  dbt
Snowflake  ECOM.STAGING    (parsed + deduplicated views)
        │
        ▼  dbt
Snowflake  ECOM.ANALYTICS  (star schema tables)
        │
        ▼
Power BI (Import mode, read-only role)

Airflow will schedule the dbt runs   (planned)
```

## Status

- [x] **Phase 1:** Kafka in KRaft mode via Docker Compose (no ZooKeeper)
- [x] **Phase 2:** Event producer with deliberate data-quality problems
- [x] **Phase 3:** Snowflake RAW layer + micro-batch consumer
- [x] **Phase 4:** dbt staging and marts, with tests and docs
- [x] **Phase 5:** Power BI dashboard on the marts layer
- [ ] **Phase 6:** Airflow orchestration *(planned)*
- [ ] SCD Type 2 snapshot for customer history *(planned)*

## Tech stack

| Tool | Role |
|---|---|
| Apache Kafka 3.8 (KRaft) | Event streaming backbone |
| Docker Compose | Runs Kafka locally |
| Python (`confluent-kafka`, `Faker`) | Event producer and consumer |
| Snowflake | Cloud data warehouse |
| dbt (dbt-snowflake) | SQL transformations, tests, docs |
| Power BI Desktop | Dashboard |
| Apache Airflow | Orchestration *(planned)* |

## Project structure

```
.
├── docker-compose.yml     # Kafka broker + controller (KRaft)
├── producer.py            # Generates fake e-commerce events
├── consumer.py            # Kafka → Snowflake micro-batch loader
├── requirements.txt
├── .env.example           # Config template (copy to .env)
├── ecom_dbt/              # dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml       # reads credentials from environment variables
│   ├── macros/            # schema naming override
│   └── models/
│       ├── staging/       # stg_orders, stg_payments, stg_customers (views)
│       └── marts/         # fct_orders, dim_customers, dim_products,
│                          # dim_date, agg_daily_revenue (tables)
├── docs/                  # screenshots
└── README.md
```

## Data model

**Events**

| Topic | Event types | Key |
|---|---|---|
| `orders` | `order_placed`, `order_shipped`, `order_cancelled` | `order_id` |
| `payments` | `payment_succeeded`, `payment_failed` | `order_id` |
| `customers` | `customer_created`, `customer_updated` | `customer_id` |

**Deliberate mess:** about 3% of events are sent twice, about 2% have a required field set to `null`, about 5% arrive late, and `customer_updated` events change city and email.

**Star schema (ECOM.ANALYTICS)**

| Model | Type | Grain |
|---|---|---|
| `fct_orders` | Fact | One row per order, with latest status and payment outcome |
| `dim_customers` | Dimension | One row per customer (latest details) plus an `UNKNOWN` row |
| `dim_products` | Dimension | One row per product |
| `dim_date` | Dimension | One row per calendar day |
| `agg_daily_revenue` | Summary | One row per day |

## Results

How the numbers move through the pipeline:

| Layer | Result |
|---|---|
| Kafka `orders` topic | 1,297 messages |
| Snowflake RAW | 1,297 rows (nothing lost between Kafka and Snowflake) |
| dbt staging | 1,260 rows (37 duplicate events removed) |
| dbt tests | 28 data tests; 2 intentional warnings (missing `customer_id`, missing `amount`) |
| Orders with missing customer | 16, kept in the fact table under an `UNKNOWN` customer |

## Quick start

**Prerequisites:** Docker Desktop (running), Python 3.10–3.12, a Snowflake account, Power BI Desktop (Windows).

### 1. Kafka and the producer

```bash
docker compose up -d
python -m venv .venv
.venv\Scripts\Activate.ps1          # Windows PowerShell
pip install -r requirements.txt
python producer.py --rate 5         # ~5 orders/sec, Ctrl+C to stop
```

Check that events are in Kafka:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
```

### 2. Snowflake setup

Create the `ECOM` database with `RAW`, `STAGING`, and `ANALYTICS` schemas, an X-Small warehouse `ECOM_WH` (60-second auto-suspend) with a resource monitor, and three roles:

- `ECOM_ROLE` for the pipeline (read/write)
- `ECOM_USER`, a service user that logs in with **key-pair authentication**
- `ECOM_BI_ROLE`, read-only on `ANALYTICS`, used by Power BI

Create the three RAW tables (`ORDERS_RAW`, `PAYMENTS_RAW`, `CUSTOMERS_RAW`), each with a `VARIANT` column for the JSON plus Kafka topic, partition, and offset columns.

### 3. Load Kafka into Snowflake

```bash
cp .env.example .env     # fill in account identifier and key path
pip install snowflake-connector-python cryptography python-dotenv
python consumer.py
```

### 4. Transform with dbt

dbt runs in its own virtual environment so its dependencies stay separate:

```powershell
python -m venv .venv-dbt
.venv-dbt\Scripts\Activate.ps1
pip install dbt-snowflake
$env:SNOWFLAKE_ACCOUNT="<orgname-accountname>"
$env:SNOWFLAKE_USER="ECOM_USER"
$env:SNOWFLAKE_PRIVATE_KEY_PATH="<full path to rsa_key.p8>"
cd ecom_dbt
dbt debug
dbt build
dbt docs generate
dbt docs serve
```

### 5. Dashboard

In Power BI Desktop, choose **Get Data → Snowflake**, set the warehouse to `ECOM_WH` and the role to `ECOM_BI_ROLE`, use **Import** mode, and load the `ANALYTICS` tables. Relationships (all many-to-one, single direction):

- `FCT_ORDERS[CUSTOMER_ID]` → `DIM_CUSTOMERS[CUSTOMER_ID]`
- `FCT_ORDERS[PRODUCT_ID]` → `DIM_PRODUCTS[PRODUCT_ID]`
- `FCT_ORDERS[ORDER_DATE]` → `DIM_DATE[DATE_DAY]`

Measures: Total Orders, Gross Order Value, Net Revenue (paid and not cancelled), Average Order Value, Cancellation Rate, Failed Payment Rate.

## Design decisions and trade-offs

- **KRaft instead of ZooKeeper.** Kafka's built-in Raft consensus manages cluster metadata, so there is one less system to run. A single node acts as both broker and controller, fine for development; production would use several brokers and a dedicated controller quorum.
- **ELT, not ETL.** Raw JSON lands untouched in a `VARIANT` column, and transformation happens afterwards inside Snowflake with dbt. The raw layer stays replayable, and the heavy compute runs in the warehouse.
- **Micro-batch loading.** The consumer flushes when a batch reaches `BATCH_SIZE` events or `BATCH_SECONDS` have passed. Larger batches mean fewer, cheaper loads but higher latency; smaller ones mean fresher data but more overhead.
- **Stage + `COPY INTO`, not row-by-row inserts.** Each batch is uploaded to a Snowflake stage and bulk-loaded, which is much faster and cheaper.
- **At-least-once delivery.** Offsets are committed only after a batch loads. A crash can cause duplicates, so RAW keeps topic, partition, and offset, and dbt deduplicates on `event_id`.
- **Views for staging, tables for marts.** Staging views always reflect RAW; marts are physical tables that refresh when `dbt build` runs.
- **Unknown member.** Orders with a missing customer link to an `UNKNOWN` row in `dim_customers`, so they are kept and the relationships stay valid, instead of being dropped.
- **Warn, don't fail, on known-bad data.** Tests for the intentional nulls are set to `warn`, so data quality problems are reported loudly without blocking the pipeline.
- **Least privilege.** The pipeline uses a read/write role through a key-pair service user; Power BI uses a separate read-only role.
- **Power BI Import mode.** Fast dashboards and low Snowflake cost; the trade-off is that data is only as fresh as the last `dbt build` plus refresh.
- **Cost controls.** X-Small warehouse, 60-second auto-suspend, and a resource monitor.
- **Secrets stay out of git.** Credentials live in `.env` and environment variables, the private key in a git-ignored `.p8` file.

## Next steps

- Airflow DAG running `dbt build` on a schedule, plus a freshness check
- SCD Type 2 snapshot so customer city and email changes keep their history
- Convert `fct_orders` to an incremental model
- Slack alerts on failed runs or stale data
- CI with GitHub Actions running `dbt build` on pull requests
- Swap the Python consumer for the Snowflake Kafka Connector and compare

## Cleanup

```bash
docker compose down -v      # stop Kafka and delete its data
```