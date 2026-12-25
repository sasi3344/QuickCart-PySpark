# QuickCart – Data Quality Report

**Pipeline Batch ID:** `batch_2025_v1`  
**Engine:** Apache PySpark `4.2.0` (ANSI-safe parsing with `try_cast` / `try_to_date`)  
**Source:** Raw CSV landing zone (`data/raw/`)

---

## 1. Executive Summary

Every row ingested from the five raw datasets is accounted for (`source_rows = accepted_rows + rejected_rows`). Invalid rows are **never silently dropped** — they are quarantined in `data/processed/rejected/` with `source_dataset`, `issue_category`, and `rejection_reason` for investigation.

| Dataset | Source Rows | Accepted (Clean) | Rejected (Quarantined) | Non-Blocking Attribute Issues | Accounted Delta |
|---|---:|---:|---:|---:|---:|
| `orders` | 101,500 | 94,289 | 7,211 | 0 | 0 |
| `customers` | 12,000 | 12,000 | 0 | 89 | 0 |
| `products` | 600 | 600 | 0 | 22 | 0 |
| `payments` | 62,327 | 62,040 | 287 | 0 | 0 |
| `deliveries` | 60,047 | 59,926 | 121 | 0 | 0 |

---

## 2. Orders Rejection Breakdown by Category

Total rejected order-line rows: **7,211** (7.10% of 101,500 raw rows).

| Issue Category | Rejected Rows | Share of Rejections |
|---|---:|---:|
| `INVALID_NUMERIC` | 2,731 | 37.87% |
| `NULL_BUSINESS_KEY` | 1,968 | 27.29% |
| `DUPLICATE_KEY` | 1,500 | 20.80% |
| `MALFORMED_DATE` | 1,012 | 14.03% |

---

## 3. Detailed Issue Breakdown (All Datasets)

| Source Dataset | Issue Category | Rejection / Issue Reason | Count |
|---|---|---|---:|
| `orders` | `DUPLICATE_KEY` | `DUPLICATE_ORDER_LINE_KEY` | 1,500 |
| `orders` | `NULL_BUSINESS_KEY` | `MISSING_CUSTOMER_ID` | 1,195 |
| `orders` | `MALFORMED_DATE` | `MALFORMED_ORDER_DATE` | 1,012 |
| `orders` | `NULL_BUSINESS_KEY` | `MISSING_PRODUCT_ID` | 773 |
| `orders` | `INVALID_NUMERIC` | `NON_POSITIVE_QUANTITY` | 606 |
| `orders` | `INVALID_NUMERIC` | `NEGATIVE_DISCOUNT` | 533 |
| `orders` | `INVALID_NUMERIC` | `NON_POSITIVE_UNIT_PRICE` | 533 |
| `orders` | `INVALID_NUMERIC` | `DISCOUNT_EXCEEDS_GROSS` | 490 |
| `orders` | `INVALID_NUMERIC` | `INVALID_QUANTITY_TYPE` | 405 |
| `orders` | `INVALID_NUMERIC` | `INVALID_UNIT_PRICE_TYPE` | 164 |
| `payments` | `MALFORMED_DATE` | `MALFORMED_PAYMENT_DATE` | 173 |
| `payments` | `INVALID_NUMERIC` | `NON_POSITIVE_PAYMENT_AMOUNT` | 114 |
| `deliveries` | `MALFORMED_DATE` | `DELIVERY_BEFORE_DISPATCH` | 121 |
| `customers` | `NULL_ATTRIBUTE` | `MISSING_EMAIL` | 52 |
| `customers` | `MALFORMED_DATE` | `MALFORMED_REGISTRATION_DATE` | 37 |
| `products` | `UNEXPECTED_CATEGORY` | 10 distinct non-standard values (`Electronix`, `MISC_UNKNOWN`, `fashion `, `Home_Kitchen`, `N/A`, `INVALID_CAT`, `Beauty&Care`, `UNKNOWN`, `Grocery!`, `Gadgets`) | 18 |
| `products` | `INVALID_NUMERIC` | `NON_POSITIVE_LIST_PRICE` | 4 |

---

## 4. Applied Validation Rules & Remediation Policy

1. **Required Business Keys:** Blank/null `order_id`, `customer_id`, `product_id`, `payment_id`, or `delivery_id` rows are quarantined.
2. **Quantity:** Must parse strictly as an integer and satisfy `quantity > 0`.
3. **Unit Price:** Must parse as numeric and satisfy `unit_price > 0`.
4. **Discount:** Must satisfy `0 <= discount <= quantity * unit_price`.
5. **Dates:** Parsed safely across `yyyy-MM-dd`, `dd-MM-yyyy`, `yyyy/MM/dd`, and `MM/dd/yyyy` using `try_to_date`. Unparseable calendar values (e.g., `2025-13-45`) are quarantined.
6. **Duplicate Detection:** Documented order-line business key is `(order_id, product_id)`. Deterministic `row_number()` keeps the first record and routes all duplicates (`1,500` rows) to `data/processed/rejected/orders/`.
7. **Unexpected Product Categories:** Standardised to `Uncategorised` while retaining the exact original text in `raw_category` and flagging `unexpected_category_flag = true`.
8. **Cross-Table Referential Exceptions:** Missing/orphan customer, product, payment, and delivery records are **preserved** via `LEFT` / `FULL OUTER` joins and reported in `output/reconciliation/`.

Raw CSV audit reports:
- `output/quality_reports/data_quality_summary.csv`
- `output/quality_reports/ingestion_stats.csv`
- `output/quality_reports/injected_issues_summary.csv`
