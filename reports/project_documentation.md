# QuickCart – Project Documentation, Diagrams, Contribution Template & Demo Script

## 1. Architecture Diagram

```mermaid
flowchart LR
    subgraph SRC["Raw Source Layer (CSV)"]
        O["orders.csv (101,500 rows)"]
        C["customers.csv (12,000 rows)"]
        P["products.csv (600 rows)"]
        PM["payments.csv (62,327 rows)"]
        D["deliveries.csv (60,047 rows)"]
    end

    subgraph ING["Bronze Ingestion (PySpark)"]
        EX["Explicit StringType Schema + _corrupt_record"]
    end

    subgraph DQ["Silver Data Quality & Cleansing"]
        VAL["ANSI-Safe try_cast / try_to_date + Dedup (order_id, product_id)"]
        CLN["Clean DataFrames (data/processed/clean/)"]
        REJ["Rejected Quarantine (data/processed/rejected/)"]
    end

    subgraph INT["Integration & Enrichment"]
        PA["Aggregate Payments to order_id"]
        DA["Aggregate Deliveries to order_id"]
        JOIN["Broadcast LEFT JOIN Masters + LEFT JOIN Summaries"]
    end

    subgraph GOLD["Gold Analytics & Storage"]
        PQ["Partitioned Parquet (order_month)"]
        SQL["Spark SQL Views (11 Queries)"]
        WIN["Window Functions (Top 10 / Running / Latest)"]
        RPT["Business CSVs + Charts + Reconciliation"]
    end

    subgraph EXT["Advanced Extensions"]
        A1["A1: SCD Type 2 Customer History"]
        A2["A2: Incremental Watermark + Idempotent Batch 2"]
    end

    SRC --> ING --> DQ
    VAL --> CLN
    VAL --> REJ
    CLN --> INT
    PA --> JOIN
    DA --> JOIN
    JOIN --> GOLD
    CLN --> EXT
```

---

## 2. End-to-End Pipeline Workflow

```mermaid
flowchart TD
    S1["1. Load Config & Logging"] --> S2["2. Generate/Load 5 Raw CSVs"]
    S2 --> S3["3. Init SparkSession (JDK 21 + Win FS Shim)"]
    S3 --> S4["4. Ingest CSVs (Explicit Schemas)"]
    S4 --> S5["5. Validate Rules & Deduplicate"]
    S5 --> S6["6. Quarantine Rejected Rows"]
    S5 --> S7["7. Compute gross_amount, discount, net_sales"]
    S7 --> S8["8. Aggregate Payments & Deliveries to order_id"]
    S8 --> S9["9. Multi-Source Joins (0 Row Fan-Out)"]
    S9 --> S10["10. Aggregations & Window Functions"]
    S10 --> S11["11. Export Business CSVs & Partitioned Parquet"]
    S11 --> S12["12. Spark SQL Queries & Ranking Verification"]
    S12 --> S13["13. Performance Lab (T01, T02, T03/T07, T05, T08)"]
    S13 --> S14["14. Extensions A1 (SCD2) & A2 (Incremental)"]
    S14 --> S15["15. Reconciliation Report & Matplotlib Charts"]
    S15 --> S16["16. Automated pytest Verification (12 Tests)"]
```

---

## 3. Beginner-Friendly Concept Guide

- **What is a SparkSession?** The single entry point (`SparkSession.builder.getOrCreate()`) to program Spark DataFrames and Spark SQL. It manages cluster connections, configuration, and memory.
- **What is a DataFrame?** A distributed table organised into named columns (like a Pandas DataFrame or SQL table), partitioned across CPU cores / cluster nodes so it can process far more data than fits in one machine's RAM.
- **What is a Schema & Why Use Explicit Schemas?** A schema defines each column's name, data type, and nullability. Explicit schemas avoid a second full CSV scan (`inferSchema=True`), prevent silent type drift between runs, and let our Bronze layer keep raw malformed strings intact (`StringType`) so we can inspect and quarantine the exact bad text.
- **What is Distributed Processing?** Splitting data into partitions and running transformations in parallel across multiple executors/threads, combining results only when necessary (`shuffle`).
- **Window Functions (`partitionBy` vs `orderBy`):** Unlike `groupBy()`, which collapses many rows into one summary row, a Window function calculates rankings or running totals *while keeping every original row*. `partitionBy("category")` splits rows into independent groups (each category starts ranking at 1), and `orderBy(desc("total_net_sales"))` defines the sort order inside each group.
- **What is Parquet & Partitioning?** Parquet is a compressed, columnar binary file format. Analytical queries read only the columns they need (column pruning) and skip irrelevant folders (`order_month=2025-07`) via partition pruning — dramatically faster and smaller than CSV.
- **SCD Type 2 (A1):** When a customer moves cities or upgrades to `VIP`, we never overwrite their old record. We close the old row (`effective_end_date = 2026-01-01`, `is_current = false`) and insert a new version (`effective_start_date = 2026-01-02`, `is_current = true`, `version_num = 2`), preserving complete point-in-time history.
- **Incremental Watermark (A2):** We store the highest successfully processed `order_date` (`2025-12-31`). Batch 2 processes only rows newer than the watermark (`2026-01-01`, +3 new orders) and ignores replayed older rows (`2` duplicates). Rerunning Batch 2 produces `0` new rows (`idempotent = True`).

---

## 4. Individual Contribution Report Template

| Team Member | Role | Modules Owned | GitHub Commit Link | Key Verification Evidence |
|---|---|---|---|---|
| *(Your Name)* | Data Engineer & PySpark Developer | All modules (`src/`, `tests/`, `notebooks/`, `reports/`) | `https://github.com/<user>/<repo>/commit/<sha>` | `logs/execution_summary.json`, `pytest -v` output |

---

## 5. 5–10 Minute Project Demonstration Script

1. **Minute 0–1 (Problem & Environment):** Explain QuickCart's Pandas OOM problem and show the two real Windows environment issues caught & fixed (`JAVA_HOME` → JDK 21, missing `winutils.exe` → pure-Java `tools/win-local-fs.jar` shim).
2. **Minute 1–2 (Raw Data & Ingestion):** Show the 5 raw CSV datasets (`101,500` orders, `12,000` customers, `600` products, `62,327` payments, `60,047` deliveries) and explain why Bronze reads use explicit `StringType` schemas.
3. **Minute 2–3.5 (Data Quality & Quarantine):** Open `reports/data_quality_report.md` and `data/processed/rejected/orders_rejected.csv`. Show how all `7,211` bad orders are preserved with reasons (`1,500` duplicates, `1,968` null keys, `2,731` invalid numerics, `1,012` malformed dates).
4. **Minute 3.5–5 (Integration, Aggregations & Windows):** Walk through `src/joins.py` showing why payments/deliveries are aggregated to `order_id` grain first. Show `revenue_by_category.csv`, `top_10_products_per_category.csv`, and `running_daily_revenue.csv`.
5. **Minute 5–6.5 (Parquet & Spark SQL):** Show `output/parquet/integrated_orders/order_month=...` folders and `parquet_verification.csv` (all 8 tables verified `True`). Show `output/sql_reports/sql_verification.json` confirming SQL vs DataFrame ranking parity.
6. **Minute 6.5–8 (Performance Lab Evidence):** Present `reports/performance_report.md`:
   - T02: `144 → 12` Parquet files (**91.67% reduction**)
   - T03/T07: Buggy join added `+5,672` rows & **`+₹152.49M`** revenue inflation → fixed to `delta = 0`
   - T05: `BroadcastHashJoin` **1.24× faster** than `SortMergeJoin`
   - T01: `Mumbai` skew (`41.58%`) & honest local vs cluster analysis
7. **Minute 8–9.5 (Extensions & Automation):** Show `scd2_change_history_sample.csv` (A1) and `batch_execution_log.json` (A2 proving Batch 2 rerun adds `0` duplicates). Finish by running `python -m pytest -v` and highlighting the automated test results.
