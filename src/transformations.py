"""
Mission 4 - Financial & Temporal Transformations.

Computes line-level commercial metrics required by the PDF:
  - gross_amount    = quantity * unit_price
  - discount_amount = discount
  - net_sales       = gross_amount - discount_amount
  - discount_pct    = (discount_amount / gross_amount) * 100
Plus calendar attributes (order_year, order_month, order_quarter, is_weekend)
to simplify time-series slicing, partitioning, and Spark SQL analytics.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger("quickcart.transformations")


def enrich_order_metrics(clean_orders: DataFrame) -> DataFrame:
    """Add gross_amount, discount_amount, net_sales, and calendar attributes."""
    logger.info("Computing gross_amount, discount_amount, net_sales, and calendar attributes...")

    df = (
        clean_orders
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("discount_amount", F.round(F.col("discount"), 2))
        .withColumn(
            "net_sales",
            F.round((F.col("quantity") * F.col("unit_price")) - F.col("discount"), 2),
        )
        .withColumn(
            "discount_pct",
            F.when(
                F.col("gross_amount") > 0,
                F.round((F.col("discount_amount") / F.col("gross_amount")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("order_quarter", F.concat(F.lit("Q"), F.quarter("order_date")))
        .withColumn("day_of_week", F.dayofweek("order_date"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
    )
    return df
