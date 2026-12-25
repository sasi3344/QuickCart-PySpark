# QuickCart – Output Screenshots & Execution Evidence

This document showcases the generated analytical charts and real execution outputs produced by `python run_pipeline.py --batch-id batch_2025_v1`.

---

## 1. Monthly Net Sales Trend
![Monthly Net Sales Trend](../output/charts/monthly_net_sales.png)

## 2. Revenue by Product Category
![Revenue by Product Category](../output/charts/revenue_by_category.png)

## 3. Revenue Share by Sales Channel
![Revenue Share by Sales Channel](../output/charts/revenue_by_channel.png)

## 4. Order-Line Distribution by City (T01 Data Skew Evidence)
![City Skew Distribution](../output/charts/city_skew_distribution.png)

## 5. Payment Records by Status
![Payment Status Summary](../output/charts/payment_status_summary.png)

---

## 6. Console Output Snapshot – Pipeline Execution Summary

```text
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation | Reconciliation complete | all_checks_passed=True
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Orders Raw = Clean + Rejected | expected=101500 | actual=101500
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Duplicate Order-Line Keys in Clean Output | expected=0 | actual=0
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Joined Order Lines vs Clean Order Lines (No Fan-Out) | expected=94289 | actual=94289
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Net Sales Pre-Integration vs Post-Integration | expected=2517679823.81 | actual=2517679823.81
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Integrated Parquet Read-Back Row Count | expected=94289 | actual=94289
2026-12-25 10:32:25 | INFO    | batch_2025_v1 | quickcart.reconciliation |   [PASS] Integrated Parquet Read-Back Net Sales | expected=2517679823.81 | actual=2517679823.81
2026-12-25 10:32:28 | INFO    | batch_2025_v1 | quickcart.pipeline | Saved presentation charts to ...\output\charts
2026-12-25 10:32:28 | INFO    | batch_2025_v1 | quickcart.pipeline | PIPELINE COMPLETED SUCCESSFULLY | duration=604.86s | recon_pass=True | parquet_match=True

=== QUICKCART PIPELINE FINAL SUMMARY ===
Status                : SUCCESS
Batch ID              : batch_2025_v1
Spark Version         : 4.2.0
Total Duration (sec)  : 604.86
Orders Raw/Clean/Rej  : {'total': 101500, 'valid': 94289, 'rejected': 7211}
Net Sales Preserved   : Rs 2,517,679,823.81 (diff=0.0)
Parquet Verified      : True
Reconciliation Passed : True
```

---

## 7. Key Verified Output Files
- **Business CSVs (22 files):** [`output/business_reports/`](../output/business_reports/)
- **Spark SQL CSVs (11 queries):** [`output/sql_reports/`](../output/sql_reports/)
- **Partitioned Parquet (8 tables):** [`output/parquet/`](../output/parquet/)
- **Performance Plans & Benchmarks:** [`output/performance/`](../output/performance/)
- **Reconciliation Evidence:** [`output/reconciliation/`](../output/reconciliation/)
- **Extensions (SCD2 & Incremental):** [`output/extensions/`](../output/extensions/)
- **Full Pipeline Log:** [`logs/pipeline.log`](../logs/pipeline.log)
