# QuickCart – Large-Scale Data Processing Using PySpark

A complete, modular, reproducible, and GitHub-ready **PySpark Data Engineering** project built for the **Day 05 Real-Time Model Hackathon**. It replaces QuickCart's slow, memory-constrained Pandas workflow with a scalable PySpark pipeline handling **100,000+ order-line records** across five relational e-commerce datasets.

---

## Business Problem

QuickCart receives order, customer, product, payment, and delivery feeds from its **Website** and **Mobile App**. Rapid data growth caused the legacy Pandas workflow to run slowly, hit out-of-memory (OOM) errors, and produce inconsistent revenue reports due to uncleaned defects and join fan-out.

This project delivers an automated end-to-end PySpark solution with strict data-quality quarantining, zero-fan-out multi-source integration, window analytics, partitioned Parquet storage, Spark SQL reporting, live performance benchmarks, SCD Type 2 history, incremental watermark processing, full reconciliation, and automated tests.

---

## High-Level Architecture

```mermaid
flowchart LR
    RAW["Raw CSVs (5 Datasets)\n101,500 Orders"] --> BRZ["Bronze Ingestion\n(Explicit String Schemas)"]
    BRZ --> DQ["Data Quality Engine\n(Clean + Quarantine)"]
    DQ --> CLN["Clean Silver Data"]
    DQ --> REJ["Rejected Records\n(With Reasons)"]
    CLN --> INT["Pre-Aggregated Multi-Source Joins\n(Zero Row Fan-Out)"]
    INT --> GOLD["Gold Layer:\nPartitioned Parquet, Spark SQL,\nWindow KPIs, Charts"]
    CLN --> EXT["A1: SCD Type 2\nA2: Incremental Watermark"]
```

---

## Technology Stack

- **Python** `3.10.0`
- **Java** `21.0.4 LTS` (`C:\Program Files\Java\jdk-21`)
- **Apache Spark / PySpark** `4.2.0` (with Spark SQL & Adaptive Query Execution)
- **Storage:** CSV (raw source & flat summary reports), Snappy-compressed Parquet (curated & partitioned by `order_month`)
- **Visualisation & Small-Scale Inspection:** Pandas `2.3.3`, Matplotlib `3.10.9`
- **Testing:** `pytest 8.3.5`
- **Windows Compatibility:** Self-contained pure-Java shim (`tools/win-local-fs.jar`) so native Spark Parquet/partitioned writes run locally without downloading external `winutils.exe` binaries.

---

## Environment Setup & Windows Troubleshooting

During initial environment inspection on Windows, two real setup issues were discovered and automatically handled by `src/spark_session.py`:
1. **Stale `JAVA_HOME`:** System `JAVA_HOME` pointed to non-existent `jdk-22`, while `jdk-21` was installed. `spark_session.py` automatically detects and sets `JAVA_HOME=C:\Program Files\Java\jdk-21` and `PYSPARK_PYTHON=sys.executable`.
2. **Missing `HADOOP_HOME` / `winutils.exe`:** Native Spark Parquet commits fail on Windows with `FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset`. Our self-contained pure-Java filesystem shim (`tools/win-local-fs.jar`, source in `tools/src/`) eliminates POSIX permission/native `access0` calls so partitioned Parquet writes work natively in local mode.

### Installation
```powershell
pip install -r requirements.txt
```

---

## Project Structure

```text
QuickCart_PySpark_Project/
├── data/
│   ├── raw/                  # 5 generated CSVs (orders, customers, products, payments, deliveries)
│   └── processed/
│       ├── clean/            # Validated & typed Parquet tables
│       ├── rejected/         # Quarantined records (Parquet + flat CSV for inspection)
│       └── integrated/       # Partitioned order-line fact table (order_month)
├── output/
│   ├── parquet/              # 8 curated analytics Parquet datasets (verified by read-back)
│   ├── business_reports/     # 22 business, window & exception CSV reports
│   ├── quality_reports/      # Ingestion stats, injected issues & DQ summary
│   ├── reconciliation/       # Stage counts, balance checks & Parquet verification
│   ├── sql_reports/          # 11 executed Spark SQL CSV outputs + quickcart_queries.sql
│   ├── performance/          # Real before/after benchmarks + physical explain() plans
│   ├── extensions/           # A1 SCD Type 2 history & A2 incremental watermark state/logs
│   └── charts/               # 5 Matplotlib presentation charts
├── src/                      # Modular PySpark pipeline (16 Python modules)
├── notebooks/                # quickcart_analysis.ipynb
├── logs/                     # pipeline.log & execution_summary.json
├── reports/                  # data_quality_report.md, performance_report.md, project_documentation.md
├── tests/                    # Automated pytest suite (12 unit & integration tests)
├── tools/                    # Pure-Java Windows local FS shim (source + jar)
├── run_pipeline.py           # Single-command pipeline runner
└── requirements.txt
```

---

## How to Run

### 1. Run the Full End-to-End Pipeline
```powershell
python run_pipeline.py
```
Optional flags:
```powershell
python run_pipeline.py --regenerate-raw --num-orders 100000 --seed 42 --batch-id batch_2025_v1
python run_pipeline.py --skip-perf --skip-extensions   # Fast core rerun
```

### 2. Run Automated Tests
```powershell
python -m pytest -v
```

### 3. Explore Interactively
Open `notebooks/quickcart_analysis.ipynb` in VS Code / Jupyter.

---

## Verified Key Results (`batch_2025_v1`)

### Dataset Volume & Data Quality
| Dataset | Raw Rows | Clean Rows | Rejected Rows | Notes |
|---|---:|---:|---:|---|
| `orders.csv` | 101,500 | 94,289 | 7,211 | 1,500 dupes, 1,968 null keys, 2,731 invalid numerics, 1,012 bad dates |
| `customers.csv` | 12,000 | 12,000 | 0 | 52 blank emails & 37 bad registration dates logged |
| `products.csv` | 600 | 600 | 0 | 18 unexpected categories standardised to `Uncategorised`; 4 negative prices |
| `payments.csv` | 62,327 | 62,040 | 287 | 173 malformed dates, 114 non-positive amounts |
| `deliveries.csv` | 60,047 | 59,926 | 121 | 121 `delivery_date < dispatch_date` anomalies |

### Commercial & Reconciliation Highlights
- **Total Net Sales Preserved:** **`₹2,517,679,823.81`** (`pre_join - post_join = ₹0.00`)
- **Zero Join Fan-Out:** `94,289` order lines before join = `94,289` after join (`delta = 0`)
- **Parquet Read-Back Verified:** All 8 curated Parquet outputs matched exact row counts (`clean_orders` & `integrated_orders` partitioned into **12 `order_month` folders**, 1 file each)
- **Spark SQL Parity:** All 11 queries executed; Top-10 product and Top-10 customer SQL Window rankings match DataFrame Window rankings **100%**
- **Channel Split:** Mobile App `61.71%` (`₹1.55B`) | Website `38.29%` (`₹0.96B`)

### Performance Troubleshooting Highlights
- **T01 (Data Skew):** `Mumbai` = `41.58%` of order lines (`10.85×` smallest city); salted aggregation verified identical totals.
- **T02 (Small Files):** Reduced Parquet files from **`144 → 12` (91.67% reduction)**; write `1.625s → 0.633s`, read `0.508s → 0.318s`.
- **T03/T07 (Join Fan-Out):** Naive direct payments join inflated rows by **`+5,672`** and net sales by **`+₹152.49M (+6.06%)`**; pre-aggregation fixed both to **`0` delta**.
- **T05 (Broadcast Join):** `BroadcastHashJoin` ran **1.24× faster** than `SortMergeJoin` (`0.552s` vs `0.685s`).
- **T08 (Rerun Duplicates):** Naive append doubled `5,000 → 10,000`; idempotent overwrite kept **`5,000`**.

### Advanced Extensions
- **A1 (SCD Type 2):** `12,000` initial customers → 5 moved city/segment (old versions closed with `is_current=false`) + 2 new customers → **`12,007` total versions** (`12,002` current, `5` historical).
- **A2 (Incremental Watermark):** Batch 1 (`94,289` rows, watermark `2025-12-31`) → Batch 2 (`3` new rows accepted, `2` replays ignored → `94,292` rows, watermark `2026-01-01`) → Batch 2 Rerun (`0` new rows accepted → **`94,292` rows, `idempotent=True`**).

---

## Limitations & Future Improvements

- **Local Mode vs Cluster:** Single-machine execution limits network-shuffle skew benchmarking; production deployment should run on EMR / Dataproc / Databricks with distributed storage (S3 / GCS / ADLS).
- **Table Format Upgrade:** Replacing full-table Parquet staging swaps in A2 with **Delta Lake / Apache Iceberg `MERGE INTO`** enables ACID transactions, time travel, and dramatically faster incremental merges.
- **Orchestration & CI/CD:** Wrap `run_pipeline.py` in Apache Airflow / Prefect DAGs with automated Great Expectations data-quality gates and GitHub Actions running `pytest`.

---

## Detailed Reports & Deliverables
- [Data Quality Report](reports/data_quality_report.md)
- [Performance Report](reports/performance_report.md)
- [Project Documentation, Diagrams & Demo Script](reports/project_documentation.md)
