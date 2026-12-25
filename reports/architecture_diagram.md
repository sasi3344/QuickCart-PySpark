# QuickCart – Architecture & Workflow Diagrams

> Visual architecture for **QuickCart – Large-Scale Data Processing Using PySpark** (Day 05 Hackathon).  
> Image version: [architecture_diagram.png](../output/charts/architecture_diagram.png)

---

## 1. System Architecture Diagram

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

## 3. Architecture Design Choices

| Layer | Technology / Pattern | Why Chosen |
|---|---|---|
| Raw Landing | CSV (`data/raw/`) | Realistic multi-source feeds with reproducible seed (`42`) & intentional defects |
| Bronze Ingestion | Explicit `StringType` `StructType` + `_corrupt_record` | Preserves raw malformed strings verbatim (no silent NULLs) and avoids expensive `inferSchema` |
| Silver Cleansing | Spark 4.x ANSI-safe `try_cast` / `try_to_date` + `row_number()` dedup | Quarantines all invalid rows cleanly into `data/processed/rejected/` with exact reasons |
| Integration | Pre-aggregated payments & deliveries (`order_id`) + `F.broadcast()` masters | Guarantees **zero row multiplication** (`delta = 0`) and eliminates shuffles on small dimensions |
| Gold Storage | Snappy Parquet partitioned by `order_month` | Column & partition pruning; `repartition("order_month")` cut file count `144 → 12` |
| Extensions | Pure PySpark SCD Type 2 (A1) & Watermark Merge (A2) | Preserves historical customer dimensions and ensures idempotent reruns |
| Windows Local Support | Pure-Java `tools/win-local-fs.jar` | Enables native Spark Parquet writes on Windows without external `winutils.exe` downloads |

---

## 4. Rendered Architecture Diagram Image

![QuickCart PySpark Architecture Diagram](../output/charts/architecture_diagram.png)
