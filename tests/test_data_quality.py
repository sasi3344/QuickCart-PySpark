"""Automated tests for data generation, schema inspection, and data-quality rules."""

from __future__ import annotations

import csv
from datetime import date

from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.data_quality import clean_orders, clean_products
from src.ingestion import RAW_SCHEMAS, read_raw_csv


def test_raw_csv_files_exist_with_min_volume(config: PipelineConfig) -> None:
    raw = config.raw_files()
    assert set(raw.keys()) == {"orders", "customers", "products", "payments", "deliveries"}
    for name, path in raw.items():
        assert path.exists(), f"Missing raw CSV: {path}"
        assert path.stat().st_size > 0, f"Empty raw CSV: {path}"

    # Count order-line records (>= 100,000 required)
    with raw["orders"].open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        row_count = sum(1 for _ in reader)
    assert header == [
        "order_id", "order_date", "customer_id", "product_id",
        "quantity", "unit_price", "discount", "channel", "city",
    ]
    assert row_count >= 100_000, f"Expected >= 100,000 orders, got {row_count}"


def test_raw_schema_columns_match(spark, config: PipelineConfig) -> None:
    df = read_raw_csv(spark, "orders", str(config.raw_files()["orders"]))
    assert df.columns == [f.name for f in RAW_SCHEMAS["orders"].fields]


def test_clean_orders_enforces_all_rules(spark, config: PipelineConfig) -> None:
    sample_rows = [
        # Valid ISO date
        ("ORD-1", "2025-05-01", "CUST-1", "PROD-1", "2", "500.0", "50.0", "Website", "Mumbai", None),
        # Valid alternate date format (dd-MM-yyyy)
        ("ORD-2", "15-06-2025", "CUST-2", "PROD-2", "1", "1000.0", "0.0", "Mobile App", "Pune", None),
        # Duplicate of ORD-1 + PROD-1 (must be quarantined)
        ("ORD-1", "2025-05-01", "CUST-1", "PROD-1", "2", "500.0", "50.0", "Website", "Mumbai", None),
        # Null customer_id
        ("ORD-3", "2025-05-02", "", "PROD-1", "1", "100.0", "0.0", "Website", "Delhi", None),
        # Null product_id
        ("ORD-4", "2025-05-02", "CUST-1", None, "1", "100.0", "0.0", "Website", "Delhi", None),
        # Non-positive quantity
        ("ORD-5", "2025-05-02", "CUST-1", "PROD-1", "0", "100.0", "0.0", "Website", "Delhi", None),
        # Invalid quantity type
        ("ORD-6", "2025-05-02", "CUST-1", "PROD-1", "abc", "100.0", "0.0", "Website", "Delhi", None),
        # Negative unit price
        ("ORD-7", "2025-05-02", "CUST-1", "PROD-1", "1", "-250.0", "0.0", "Website", "Delhi", None),
        # Negative discount
        ("ORD-8", "2025-05-02", "CUST-1", "PROD-1", "1", "250.0", "-10.0", "Website", "Delhi", None),
        # Discount exceeding gross amount
        ("ORD-9", "2025-05-02", "CUST-1", "PROD-1", "1", "200.0", "250.0", "Website", "Delhi", None),
        # Malformed date
        ("ORD-10", "2025-13-45", "CUST-1", "PROD-1", "1", "200.0", "0.0", "Website", "Delhi", None),
    ]
    raw_df = spark.createDataFrame(sample_rows, schema=RAW_SCHEMAS["orders"])
    clean_df, rej_df = clean_orders(raw_df, config)

    assert clean_df.count() == 2
    assert rej_df.count() == 9

    reasons = {r["rejection_reason"] for r in rej_df.collect()}
    expected_reasons = {
        "DUPLICATE_ORDER_LINE_KEY",
        "MISSING_CUSTOMER_ID",
        "MISSING_PRODUCT_ID",
        "NON_POSITIVE_QUANTITY",
        "INVALID_QUANTITY_TYPE",
        "NON_POSITIVE_UNIT_PRICE",
        "NEGATIVE_DISCOUNT",
        "DISCOUNT_EXCEEDS_GROSS",
        "MALFORMED_ORDER_DATE",
    }
    assert expected_reasons == reasons

    # Verify alternate date format parsed to real DateType
    ord2_dt = clean_df.filter(F.col("order_id") == "ORD-2").first()["order_date"]
    assert ord2_dt == date(2025, 6, 15)


def test_clean_products_detects_unexpected_category(spark, config: PipelineConfig) -> None:
    rows = [
        ("PROD-1", "Phone", "Electronics", "OnePlus", "20000.0", "Y", None),
        ("PROD-2", "Mystery Item", "INVALID_CAT", "BrandX", "-50.0", "Y", None),
    ]
    raw_df = spark.createDataFrame(rows, schema=RAW_SCHEMAS["products"])
    clean_df, _, attr_issues = clean_products(raw_df, config)

    p2 = clean_df.filter(F.col("product_id") == "PROD-2").first()
    assert p2["unexpected_category_flag"] is True
    assert p2["category"] == "Uncategorised"
    assert p2["list_price"] is None

    issue_cats = {r["issue_category"] for r in attr_issues.collect()}
    assert "UNEXPECTED_CATEGORY" in issue_cats
    assert "INVALID_NUMERIC" in issue_cats
