# QuickCart – Automated Testing & Validation Report

**Test Runner:** `python -m pytest -v`  
**Platform:** Windows (`win32`), Python `3.10.0`, `pytest 8.3.5`, PySpark `4.2.0`, Java `21.0.4 LTS`  
**Result:** **`12 passed, 1 warning in 2212.34s (0:36:52)`**

---

## 1. Raw `pytest -v` Execution Output

```text
============================= test session starts =============================
platform win32 -- Python 3.10.0, pytest-8.3.5, pluggy-1.7.0
cachedir: .pytest_cache
rootdir: C:\Users\sasid\.gemini\antigravity\scratch\QuickCart_PySpark_Project
plugins: anyio-4.8.0
collecting ... collected 12 items

tests/test_data_quality.py::test_raw_csv_files_exist_with_min_volume PASSED [  8%]
tests/test_data_quality.py::test_raw_schema_columns_match PASSED         [ 16%]
tests/test_data_quality.py::test_clean_orders_enforces_all_rules PASSED  [ 25%]
tests/test_data_quality.py::test_clean_products_detects_unexpected_category PASSED [ 33%]
tests/test_reconciliation.py::test_execution_summary_passed PASSED       [ 41%]
tests/test_reconciliation.py::test_reconciliation_balances_and_no_fanout PASSED [ 50%]
tests/test_reconciliation.py::test_parquet_outputs_readable_and_verified PASSED [ 58%]
tests/test_reconciliation.py::test_sql_rankings_match_window_rankings PASSED [ 66%]
tests/test_reconciliation.py::test_incremental_watermark_idempotency PASSED [ 75%]
tests/test_transformations.py::test_net_sales_and_no_join_multiplication PASSED [ 83%]
tests/test_transformations.py::test_window_rankings_running_total_and_latest_order PASSED [ 91%]
tests/test_transformations.py::test_scd_type2_preserves_history PASSED   [100%]

================= 12 passed, 1 warning in 2212.34s (0:36:52) ==================
```

---

## 2. Test Coverage Summary

| # | Test File | Test Case | Status | What It Validates |
|---:|---|---|---|---|
| 1 | `test_data_quality.py` | `test_raw_csv_files_exist_with_min_volume` | PASSED | All 5 raw CSVs exist, non-empty, exact headers, `orders.csv >= 100,000` rows |
| 2 | `test_data_quality.py` | `test_raw_schema_columns_match` | PASSED | Explicit Bronze `StructType` matches CSV columns |
| 3 | `test_data_quality.py` | `test_clean_orders_enforces_all_rules` | PASSED | Null keys, dupes, bad qty/price/discount, malformed dates quarantined; multi-format dates parsed |
| 4 | `test_data_quality.py` | `test_clean_products_detects_unexpected_category` | PASSED | Unexpected categories standardised & flagged; negative list price caught |
| 5 | `test_reconciliation.py` | `test_execution_summary_passed` | PASSED | Pipeline status `SUCCESS`, reconciliation `True`, Parquet verification `True` |
| 6 | `test_reconciliation.py` | `test_reconciliation_balances_and_no_fanout` | PASSED | `source == accepted + rejected` for all 5 datasets and zero join fan-out |
| 7 | `test_reconciliation.py` | `test_parquet_outputs_readable_and_verified` | PASSED | All 8 curated Parquet tables read back from disk with exact row counts |
| 8 | `test_reconciliation.py` | `test_sql_rankings_match_window_rankings` | PASSED | Spark SQL Top-10 product/customer rankings match DataFrame Window rankings |
| 9 | `test_reconciliation.py` | `test_incremental_watermark_idempotency` | PASSED | Extension A2 Batch 2 rerun adds `0` rows and keeps total store count unchanged |
| 10 | `test_transformations.py` | `test_net_sales_and_no_join_multiplication` | PASSED | `net_sales = (qty * unit_price) - discount`; multi-payment join has `delta = 0` |
| 11 | `test_transformations.py` | `test_window_rankings_running_total_and_latest_order` | PASSED | Cumulative running revenue equals grand total; latest order per customer exact |
| 12 | `test_transformations.py` | `test_scd_type2_preserves_history` | PASSED | Changed customer closes v1 (`is_current=False`) and opens v2 (`is_current=True`) |

---

## 3. End-to-End Reconciliation Verification Checks

| Check | Expected | Actual | Difference | Status |
|---|---:|---:|---:|---|
| Orders Raw = Clean + Rejected | 101,500 | 101,500 | 0 | PASS |
| Duplicate Order-Line Keys in Clean Output | 0 | 0 | 0 | PASS |
| Joined Order Lines vs Clean Order Lines (No Fan-Out) | 94,289 | 94,289 | 0 | PASS |
| Net Sales Pre-Integration vs Post-Integration (INR) | 2,517,679,823.81 | 2,517,679,823.81 | 0.00 | PASS |
| Integrated Parquet Read-Back Row Count | 94,289 | 94,289 | 0 | PASS |
| Integrated Parquet Read-Back Net Sales (INR) | 2,517,679,823.81 | 2,517,679,823.81 | 0.00 | PASS |

---

## 4. Warning Note
The single warning reported by `pytest` was an unrelated upstream `DeprecationWarning` from `jupyter_client/connect.py` about `platformdirs` migration (does not affect PySpark or any test logic).
