# Olist 电商数据仓库与批流处理

使用 Olist 历史订单分析配送表现，并用两条独立任务验证每日汇总和重复消息处理。仓库基于 [ecommerce-data-warehouse](https://github.com/Abdulkadir-khalif/ecommerce-data-warehouse) 的 PostgreSQL 与 Airflow 工程扩展，沿用 [MIT 许可](LICENSE)。

| 场景 | 实验结果 | 实现 |
| --- | --- | --- |
| 订单与商品明细 | 99,441 笔源订单中有 98,666 笔含商品，共 112,650 条明细。按订单去重后，迟到和按时送达订单的平均评分分别为 2.27 和 4.29 | [业务 SQL](analysis/business_questions.sql) · [10 项质量检查](tests/test_data_quality.py) |
| 每日指标 | PySpark 写入并回读 614 个日期的 Parquet。过滤取消和缺货订单后，112,101 条明细、98,199 笔订单及商品价加运费合计 15,735,527.03，三项总数均与 PostgreSQL 一致 | [PySpark 作业](spark_jobs/build_daily_metrics.py) |
| 重复投递 | 将同一批 3 条历史商品明细回放两次。Flink 按事件 ID 去重后，已送达组的最终计数为 3，商品价合计 497.80，未含运费 | [回放脚本](streaming/replay_order_events.py) · [Flink SQL](streaming/order_status_metrics.sql) · [运行手册](docs/streaming_runbook.md) |

```text
Olist CSV ─┬─ Python / pandas → PostgreSQL → 质量检查、分析 SQL、Streamlit
           ├─ PySpark → 按下单日期汇总 → Parquet
           └─ Python 历史回放 → Kafka → Flink SQL 去重与聚合 → Kafka
```

Airflow 编排第一条流程。Spark 与 Kafka/Flink 可分别运行。原始 CSV、生成的 Parquet 和本地环境配置均不随仓库分发。

## 复现每日汇总

将 [Olist 数据集](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) 中的 `olist_orders_dataset.csv` 和 `olist_order_items_dataset.csv` 放入 `data/real/`。在项目根目录打开 PowerShell，启动 Docker Desktop 后执行以下命令。作业会覆盖 `data/processed/daily_order_metrics/`。

```powershell
docker run --rm -v "${PWD}:/workspace" spark:4.2.0-scala2.13-java17-python3-ubuntu /opt/spark/bin/spark-submit --master "local[2]" /workspace/spark_jobs/build_daily_metrics.py
```

以下查询用于在已载入相同数据的 PostgreSQL 数仓中核对三项总数。

```sql
SELECT COUNT(*) AS item_rows,
       COUNT(DISTINCT order_id) AS order_count,
       SUM(price + freight_value) AS item_amount_total
FROM warehouse.fact_orders
WHERE order_status NOT IN ('canceled', 'unavailable');
```

## Warehouse architecture

```
Raw CSVs -> Extract (Python) -> staging schema (raw, typed-as-text)
         -> Clean & transform (pandas)
         -> warehouse schema (dim_* + fact_orders, star schema)
         -> Data quality checks (pytest)  +  SQL analysis / Streamlit dashboard
```

See `docs/er_diagram.md` for the full star schema (renders natively on
GitHub — Mermaid, no external tool needed).

Orchestrated end-to-end by the `ecommerce_dw_pipeline` Airflow DAG
(`dags/ecommerce_dw_dag.py`), scheduled daily:

```
extract_raw -> clean_data -> load_dim_date -> {load_dim_geography, load_dim_product,
    load_dim_seller, load_dim_customer} -> load_fact -> run_data_quality_checks
    -> refresh_dashboard_data
```

## Tech Stack

Python (pandas, SQLAlchemy), PostgreSQL, Apache Airflow, pytest, Streamlit +
Plotly, Docker Compose, GitHub Actions. The optional extensions use Spark,
Kafka, and Flink.

## What it does

- Extracts 9 raw CSVs into a `staging` schema, incrementally where the
  source has a natural timestamp (orders, reviews), full-refresh otherwise
- Cleans nulls, types, duplicates, and category names with a per-table
  cleaning report (rows in/out, nulls handled, duplicates removed)
- Loads a proper star schema: `dim_date`, `dim_customer` (SCD Type 2),
  `dim_product`, `dim_seller`, `dim_geography`, `fact_orders`
- Every load is an idempotent upsert (`ON CONFLICT ... DO UPDATE`) —
  rerunning the pipeline after a partial failure never duplicates data
- 10 automated data quality checks (row counts, referential integrity,
  nulls, duplicates, SCD2 invariants) that fail the DAG on violation
- 6 business SQL queries: revenue trend, top categories, delivery
  performance by state, cohort retention, payment mix, review-vs-delivery
  correlation
- A filterable Streamlit dashboard with KPI cards and revenue/delivery charts

## Key Design Decisions

- **Star schema over a flat table** — dimensions are reused across facts,
  keep the fact table narrow, and match how BI tools and analysts already
  think about "by category / by state / by month" slicing.
- **SCD Type 2 on `dim_customer`** — customer city/state can change over
  time, and historical orders should reflect the location at time of
  purchase for accurate regional analysis, not wherever the customer lives
  today.
- **Idempotency by construction** — every warehouse load uses `INSERT ...
  ON CONFLICT DO UPDATE` (or the expire-then-insert SCD2 pattern), so a
  pipeline that fails halfway and reruns produces the same end state as one
  that never failed.
- **Data quality issue found**: several `order_delivered_customer_date`
  values are missing for non-delivered orders, and a handful of
  `product_category_name` values are null. Both are handled explicitly
  (nullable `delivery_date_key`/`delivery_days` rather than a fabricated
  date; category falls back to `"unknown"` rather than being dropped) — see
  `etl/clean.py` and `docs/data_dictionary.md`.

## Results / Numbers

- Real dataset: ~100K orders (Olist Brazilian E-Commerce, 2016-2018)
- Bundled sample dataset (for a first run without a Kaggle account): 1,000
  synthetic orders, shaped identically to the real CSVs
  (`scripts/generate_sample_data.py`)
- Current test files contain 10 data quality checks and 5 cleaning unit tests.
- Real Olist load: 99,441 source orders and 112,650 order-item fact rows;
  98,666 distinct orders have at least one item.
- Spark daily aggregation (excluding `canceled` and `unavailable` orders):
  614 dates, 112,101 item rows, 98,199 distinct orders, and 15,735,527.03
  in item price plus freight. The totals matched a PostgreSQL cross-check.
- Kafka/Flink demo: six replayed messages representing three distinct item
  events were deduplicated to three rows and a 497.80 item-price total.
  The current Flink job writes checkpoints to the `flink_state` Docker volume.

### Original project verification on sample data

The upstream project reports the following sample runs on PostgreSQL 16 and Airflow 2.9.1.
- `extract → clean → load` ran successfully against the bundled sample data,
  producing 600 customers, 150 products, 60 sellers, 1,000 orders, 1,383
  order line items, loaded into a 6-table star schema
- **Idempotency**: reran `extract`/`clean`/`load` a second time back-to-back
  — row counts were bit-for-bit identical (no duplication)
- **SCD Type 2**: manually changed a customer's city/state in staging and
  reran `load_dim_customer.sql` — the old row was correctly expired
  (`is_current=false`, `valid_to` set) and a new current row inserted,
  while historical `fact_orders` rows kept pointing at the original
  customer_key
- The original sample run passed 14 tests (9 data quality + 5 cleaning unit
  tests). This checkout adds a check for missing order items.
- All 6 `analysis/business_questions.sql` queries ran and returned real
  results (e.g. revenue ranged R$13.7k-24.8k/month across the sample; PR
  and SC had the highest late-delivery rates at 67% and 66%)
- The real `ecommerce_dw_dag.py` DAG was parsed and executed by real
  Airflow (`airflow dags test`) — every task succeeded, in the documented
  dependency order, including the embedded pytest data-quality task
- The Streamlit dashboard was started for real and screenshotted (see
  above) — not mocked

In the process this caught and fixed 4 real bugs that only surfaced under
actual execution: a `_loaded_at` column collision on the products/translation
merge, a missing `category_name_en` column in the staging DDL, a second
collision from reading that same derived column back as input, and a missing
`sys.path` entry that broke `etl` imports under `streamlit run`. All are
fixed in the current code.

## How to run

**With Docker (recommended):**

```bash
cp .env.example .env
docker compose up -d postgres
# wait for postgres healthcheck, then either:
python scripts/generate_sample_data.py          # sample data, or
# download the real CSVs from Kaggle into data/raw/ instead

docker compose run --rm airflow-init
docker compose up -d airflow-webserver airflow-scheduler dashboard
```

Airflow UI: http://localhost:8080 — trigger `ecommerce_dw_pipeline`.
Dashboard: http://localhost:8501

**Without Docker (local Postgres):**

```bash
pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.1/constraints-3.11.txt"
cp .env.example .env   # point at your local Postgres

psql "$DATABASE_URL" -f sql/ddl/01_staging_schema.sql
psql "$DATABASE_URL" -f sql/ddl/02_warehouse_schema.sql

python scripts/generate_sample_data.py   # or download the real Kaggle CSVs into data/raw/
python -m etl.extract
python -m etl.clean
python -m etl.load

pytest tests/ -v
streamlit run dashboard/app.py
```

## Data Source

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
— real, anonymized orders from an actual Brazilian marketplace (2016-2018),
with real missing values, inconsistent categories, and delivery delays.
Download and place the CSVs in `data/raw/` to run against the full dataset
instead of the bundled sample.

For the local real-data run described above, the CSVs were placed in
`data/real/`, kept separate from the sample, and `RAW_DATA_DIR` was set to
`/opt/airflow/data/real`. The streaming replay script also reads `data/real/`.

## Project Structure

```
ecommerce-data-warehouse/
├── sql/ddl/            staging + warehouse schema
├── sql/transforms/     one idempotent upsert script per dim/fact
├── etl/                extract.py, clean.py, load.py
├── dags/                Airflow DAG
├── tests/               pytest data quality + unit tests
├── analysis/             business_questions.sql
├── dashboard/            Streamlit app
├── scripts/              synthetic sample data generator
├── spark_jobs/           daily batch aggregation to Parquet
├── streaming/            Olist replay script, Flink SQL and image
├── docker-compose.streaming.yml  Kafka/Flink services and state volumes
└── docs/                 ER diagram, data dictionary, streaming runbook
```

## Screenshots

**Dashboard** (upstream example)

![Dashboard](docs/dashboard_screenshot.png)

**Airflow DAG graph** (upstream example)

![Airflow DAG](docs/airflow_dag_graph.png)

## Stretch goals implemented

- [x] Incremental loading with watermarks (`etl_control.load_log`)
- [x] Idempotent upserts throughout (safe to rerun after any failure)
- [x] Logging module (console + `logs/etl_run_{date}.log`), not print
- [x] `.env`-based config, no hardcoded credentials
- [x] GitHub Actions CI running the full pipeline + test suite on every push
- [x] Indexes on `fact_orders` foreign keys and `order_date_key`
- [x] Lineage table (`etl_control.pipeline_metadata`) tracking source → target row counts
- [x] Slack webhook hook on Airflow DAG failure (placeholder if unset)
- [ ] Great Expectations layer (pytest checks cover the same assertions today)
- [ ] dbt layer (raw SQL transform scripts today)
