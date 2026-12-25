"""
Mission 4 & Business Outputs - Core Aggregations.

Generates all business KPI DataFrames from the integrated order-line dataset,
plus payment and delivery summaries from the cleansed transaction datasets:
  1. Daily net sales summary
  2. Monthly net sales summary
  3. Revenue by product category
  4. Revenue by sales channel
  5. Product performance summary
  6. Customer lifetime spend, order count, repeat-customer indicator
  7. Payment status summary
  8. Delivery duration summary (overall / courier / city)
  9. Delivery status summary
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger("quickcart.aggregations")


@dataclass
class AggregationResult:
    """Container for all aggregated business KPI DataFrames."""

    daily_sales: DataFrame
    monthly_sales: DataFrame
    category_revenue: DataFrame
    channel_revenue: DataFrame
    product_performance: DataFrame
    customer_performance: DataFrame
    payment_status_summary: DataFrame
    delivery_status_summary: DataFrame
    delivery_duration_by_courier: DataFrame
    delivery_duration_by_city: DataFrame
    order_level_facts: DataFrame


def build_aggregations(
    integrated_orders: DataFrame,
    clean_payments: DataFrame,
    clean_deliveries: DataFrame,
) -> AggregationResult:
    """Compute all required business metrics using distributed PySpark aggregations."""
    logger.info("=== STAGE: BUSINESS AGGREGATIONS ===")

    # Total net sales scalar for share-of-revenue columns (safe 1-row collect)
    total_net_sales = float(
        integrated_orders.agg(F.coalesce(F.sum("net_sales"), F.lit(0.0))).first()[0]
    )
    total_net_sales_denom = total_net_sales if total_net_sales > 0 else 1.0

    # 1. Daily net sales
    daily_sales = (
        integrated_orders
        .groupBy("order_date", "order_month")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.count("*").alias("total_order_lines"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("gross_amount"), 2).alias("gross_sales"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn("avg_order_value", F.round(F.col("net_sales") / F.col("total_orders"), 2))
        .orderBy("order_date")
    )

    # 2. Monthly net sales
    monthly_sales = (
        integrated_orders
        .groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_id").alias("active_customers"),
            F.count("*").alias("total_order_lines"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("gross_amount"), 2).alias("gross_sales"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn("avg_order_value", F.round(F.col("net_sales") / F.col("total_orders"), 2))
        .withColumn("revenue_share_pct", F.round((F.col("net_sales") / F.lit(total_net_sales_denom)) * 100.0, 2))
        .orderBy("order_month")
    )

    # 3. Revenue by product category
    category_revenue = (
        integrated_orders
        .groupBy(F.col("category_filled").alias("category"))
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.count("*").alias("total_order_lines"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("gross_amount"), 2).alias("gross_sales"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn("revenue_share_pct", F.round((F.col("net_sales") / F.lit(total_net_sales_denom)) * 100.0, 2))
        .orderBy(F.col("net_sales").desc())
    )

    # 4. Revenue by sales channel
    channel_revenue = (
        integrated_orders
        .groupBy("channel")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.count("*").alias("total_order_lines"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("gross_amount"), 2).alias("gross_sales"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_sales"), 2).alias("net_sales"),
        )
        .withColumn("avg_order_value", F.round(F.col("net_sales") / F.col("total_orders"), 2))
        .withColumn("revenue_share_pct", F.round((F.col("net_sales") / F.lit(total_net_sales_denom)) * 100.0, 2))
        .orderBy(F.col("net_sales").desc())
    )

    # 5. Product performance
    product_performance = (
        integrated_orders
        .groupBy(
            "product_id",
            F.coalesce(F.col("product_name"), F.lit("UNKNOWN_PRODUCT")).alias("product_name"),
            F.col("category_filled").alias("category"),
            F.coalesce(F.col("brand"), F.lit("UNKNOWN")).alias("brand"),
        )
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("gross_amount"), 2).alias("gross_sales"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_sales"), 2).alias("total_net_sales"),
            F.round(F.avg("unit_price"), 2).alias("avg_unit_price"),
        )
        .orderBy(F.col("total_net_sales").desc())
    )

    # 6. Order-level facts (reused by window_functions for latest order per customer)
    order_level_facts = (
        integrated_orders
        .groupBy("order_id", "customer_id", "order_date", "order_month", "channel", "city")
        .agg(
            F.count("*").alias("line_items"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("net_sales"), 2).alias("order_net_sales"),
            F.first("latest_payment_status").alias("payment_status"),
            F.first("latest_delivery_status").alias("delivery_status"),
        )
    )

    # 7. Customer performance & repeat-customer indicator
    customer_performance = (
        integrated_orders
        .groupBy(
            "customer_id",
            F.coalesce(F.col("customer_name"), F.lit("UNKNOWN_CUSTOMER")).alias("customer_name"),
            F.coalesce(F.col("customer_home_city"), F.col("city")).alias("city"),
            F.coalesce(F.col("customer_segment"), F.lit("Unknown")).alias("customer_segment"),
        )
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.count("*").alias("line_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("lifetime_gross_spend"),
            F.round(F.sum("discount_amount"), 2).alias("lifetime_discount"),
            F.round(F.sum("net_sales"), 2).alias("lifetime_spend"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("latest_order_date"),
        )
        .withColumn("avg_order_value", F.round(F.col("lifetime_spend") / F.col("order_count"), 2))
        .withColumn("is_repeat_customer", F.col("order_count") > 1)
        .orderBy(F.col("lifetime_spend").desc())
    )

    # 8. Payment status summary (from clean_payments grain)
    total_pay_rows = clean_payments.count() or 1
    payment_status_summary = (
        clean_payments
        .groupBy("payment_status")
        .agg(
            F.count("*").alias("payment_records"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.round(F.sum("payment_amount"), 2).alias("total_payment_amount"),
            F.round(F.avg("payment_amount"), 2).alias("avg_payment_amount"),
        )
        .withColumn("record_share_pct", F.round((F.col("payment_records") / F.lit(total_pay_rows)) * 100.0, 2))
        .orderBy(F.col("payment_records").desc())
    )

    # 9. Delivery status summary (from clean_deliveries grain)
    total_del_rows = clean_deliveries.count() or 1
    delivery_status_summary = (
        clean_deliveries
        .groupBy("delivery_status")
        .agg(
            F.count("*").alias("delivery_records"),
            F.countDistinct("order_id").alias("distinct_orders"),
        )
        .withColumn("record_share_pct", F.round((F.col("delivery_records") / F.lit(total_del_rows)) * 100.0, 2))
        .orderBy(F.col("delivery_records").desc())
    )

    # 10. Delivery duration summary (only valid completed deliveries with delivery_date >= dispatch_date)
    del_with_dur = (
        clean_deliveries
        .filter(F.col("delivery_date").isNotNull())
        .withColumn("delivery_duration_days", F.datediff("delivery_date", "dispatch_date"))
        .filter(F.col("delivery_duration_days") >= 0)
    )

    delivery_duration_by_courier = (
        del_with_dur
        .groupBy("courier_partner")
        .agg(
            F.count("*").alias("completed_deliveries"),
            F.round(F.avg("delivery_duration_days"), 2).alias("avg_delivery_days"),
            F.min("delivery_duration_days").alias("min_delivery_days"),
            F.max("delivery_duration_days").alias("max_delivery_days"),
            F.expr("percentile_approx(delivery_duration_days, 0.5)").alias("median_delivery_days"),
        )
        .orderBy(F.col("avg_delivery_days").asc())
    )

    delivery_duration_by_city = (
        integrated_orders
        .filter(F.col("delivery_duration_days").isNotNull() & (F.col("delivery_duration_days") >= 0))
        .select("order_id", "city", "delivery_duration_days")
        .distinct()
        .groupBy("city")
        .agg(
            F.count("*").alias("delivered_orders"),
            F.round(F.avg("delivery_duration_days"), 2).alias("avg_delivery_days"),
            F.min("delivery_duration_days").alias("min_delivery_days"),
            F.max("delivery_duration_days").alias("max_delivery_days"),
        )
        .orderBy(F.col("avg_delivery_days").asc())
    )

    logger.info("Business aggregations completed successfully.")
    return AggregationResult(
        daily_sales=daily_sales,
        monthly_sales=monthly_sales,
        category_revenue=category_revenue,
        channel_revenue=channel_revenue,
        product_performance=product_performance,
        customer_performance=customer_performance,
        payment_status_summary=payment_status_summary,
        delivery_status_summary=delivery_status_summary,
        delivery_duration_by_courier=delivery_duration_by_courier,
        delivery_duration_by_city=delivery_duration_by_city,
        order_level_facts=order_level_facts,
    )
