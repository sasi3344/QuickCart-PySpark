"""Automated tests for transformations, multi-source joins, and window functions."""

from __future__ import annotations

from datetime import date

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, IntegerType, StringType, StructField, StructType

from src.aggregations import build_aggregations
from src.extensions import apply_scd_type2
from src.joins import integrate_datasets
from src.transformations import enrich_order_metrics
from src.window_functions import compute_window_analytics


def _build_mini_dataset(spark):
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("order_date", DateType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", DoubleType(), False),
        StructField("discount", DoubleType(), False),
        StructField("channel", StringType(), False),
        StructField("city", StringType(), False),
        StructField("order_month", StringType(), False),
    ])
    orders = spark.createDataFrame([
        ("ORD-1", date(2025, 1, 1), "C1", "P1", 2, 100.0, 20.0, "Website", "Mumbai", "2025-01"),
        ("ORD-1", date(2025, 1, 1), "C1", "P2", 1, 300.0, 0.0, "Website", "Mumbai", "2025-01"),
        ("ORD-2", date(2025, 1, 2), "C1", "P1", 3, 100.0, 50.0, "Mobile App", "Mumbai", "2025-01"),
        ("ORD-3", date(2025, 1, 3), "C2", "P2", 1, 300.0, 30.0, "Mobile App", "Delhi", "2025-01"),
    ], schema=orders_schema)

    customers = spark.createDataFrame([
        ("C1", "Aarav Sharma", "aarav@example.com", "Mumbai", "Prime", date(2024, 1, 1)),
        ("C2", "Diya Nair", "diya@example.com", "Delhi", "Regular", date(2024, 6, 1)),
    ], ["customer_id", "customer_name", "email", "city", "customer_segment", "registration_date"])

    products = spark.createDataFrame([
        ("P1", "Widget A", "Electronics", "Electronics", False, "boAt", 100.0, "Y"),
        ("P2", "Widget B", "Fashion", "Fashion", False, "Nike", 300.0, "Y"),
    ], ["product_id", "product_name", "category", "raw_category", "unexpected_category_flag", "brand", "list_price", "active_flag"])

    # ORD-1 has TWO payment records (FAILED retry + SUCCESS) -> tests zero fan-out!
    payments = spark.createDataFrame([
        ("PAY-1", "ORD-1", date(2025, 1, 1), "UPI", 480.0, "FAILED"),
        ("PAY-2", "ORD-1", date(2025, 1, 1), "UPI", 480.0, "SUCCESS"),
        ("PAY-3", "ORD-2", date(2025, 1, 2), "Card", 250.0, "SUCCESS"),
        ("PAY-ORPHAN", "ORD-999", date(2025, 1, 2), "UPI", 999.0, "SUCCESS"),
    ], ["payment_id", "order_id", "payment_date", "payment_method", "payment_amount", "payment_status"])

    deliveries = spark.createDataFrame([
        ("DEL-1", "ORD-1", date(2025, 1, 2), date(2025, 1, 5), "DELIVERED", "Blue Dart"),
        ("DEL-2", "ORD-2", date(2025, 1, 3), date(2025, 1, 4), "DELIVERED", "Delhivery"),
    ], ["delivery_id", "order_id", "dispatch_date", "delivery_date", "delivery_status", "courier_partner"])

    return orders, customers, products, payments, deliveries


def test_net_sales_and_no_join_multiplication(spark) -> None:
    orders, customers, products, payments, deliveries = _build_mini_dataset(spark)
    enriched = enrich_order_metrics(orders)

    # Check exact line math: (2*100-20)=180, 300, (3*100-50)=250, (300-30)=270 => sum = 1000.0
    total_sales = round(float(enriched.agg(F.sum("net_sales")).first()[0]), 2)
    assert total_sales == 1000.0

    integ = integrate_datasets(enriched, customers, products, payments, deliveries)
    assert integ.join_checks["row_multiplication_delta"] == 0
    assert integ.join_checks["post_join_net_sales"] == 1000.0
    assert integ.join_checks["multi_payment_orders"] == 1
    assert integ.join_checks["missing_payment_orders"] == 1   # ORD-3
    assert integ.join_checks["unmatched_orphan_payment_orders"] == 1  # ORD-999
    assert integ.join_checks["missing_delivery_orders"] == 1  # ORD-3


def test_window_rankings_running_total_and_latest_order(spark) -> None:
    orders, customers, products, payments, deliveries = _build_mini_dataset(spark)
    enriched = enrich_order_metrics(orders)
    integ = integrate_datasets(enriched, customers, products, payments, deliveries)
    aggs = build_aggregations(integ.integrated_orders, payments, deliveries)
    wins = compute_window_analytics(
        aggs.product_performance,
        aggs.customer_performance,
        aggs.daily_sales,
        aggs.order_level_facts,
    )

    # Running cumulative revenue reaches exact grand total on final day
    running_rows = wins.running_daily_revenue.orderBy("order_date").collect()
    assert len(running_rows) == 3
    assert float(running_rows[-1]["cumulative_revenue"]) == 1000.0

    # Latest order for C1 must be ORD-2 (2025-01-02)
    c1_latest = wins.latest_customer_order.filter(F.col("customer_id") == "C1").first()
    assert c1_latest["latest_order_id"] == "ORD-2"
    assert c1_latest["latest_order_date"] == date(2025, 1, 2)


def test_scd_type2_preserves_history(spark) -> None:
    _, customers, _, _, _ = _build_mini_dataset(spark)
    init_dim = (
        customers
        .withColumn("effective_start_date", F.to_date(F.lit("2025-01-01")))
        .withColumn("effective_end_date", F.to_date(F.lit("9999-12-31")))
        .withColumn("is_current", F.lit(True))
        .withColumn("version_num", F.lit(1))
    )
    updates = spark.createDataFrame([
        ("C1", "Aarav Sharma", "aarav@example.com", "Bengaluru", "VIP", date(2024, 1, 1)),
        ("C3", "Kiran Rao", "kiran@example.com", "Pune", "New", date(2026, 1, 2)),
    ], schema=customers.schema)

    merged = apply_scd_type2(init_dim, updates, effective_date="2026-01-02")
    assert merged.count() == 4  # C1(v1 closed), C1(v2 open), C2(v1 open), C3(v1 open)

    c1_rows = merged.filter(F.col("customer_id") == "C1").orderBy("version_num").collect()
    assert len(c1_rows) == 2
    assert c1_rows[0]["city"] == "Mumbai" and c1_rows[0]["is_current"] is False
    assert c1_rows[0]["effective_end_date"] == date(2026, 1, 1)
    assert c1_rows[1]["city"] == "Bengaluru" and c1_rows[1]["is_current"] is True
    assert c1_rows[1]["effective_start_date"] == date(2026, 1, 2)
