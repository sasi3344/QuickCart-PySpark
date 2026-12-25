"""Integration tests validating end-to-end reconciliation, Parquet, SQL, and extensions."""

from __future__ import annotations

import json

from src.config import PipelineConfig


def test_execution_summary_passed(config: PipelineConfig) -> None:
    summary_path = config.paths.logs_dir / "execution_summary.json"
    assert summary_path.exists(), "Run pipeline before executing integration tests."
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["status"] == "SUCCESS"
    assert summary["reconciliation_passed"] is True
    assert summary["parquet_verification_all_match"] is True


def test_reconciliation_balances_and_no_fanout(config: PipelineConfig) -> None:
    recon_path = config.paths.reconciliation_dir / "reconciliation_report.json"
    assert recon_path.exists()
    recon = json.loads(recon_path.read_text(encoding="utf-8"))
    assert recon["all_checks_passed"] is True

    for stage in recon["stage_counts"]:
        assert stage["source_rows"] == stage["accepted_rows"] + stage["rejected_rows"]
        assert stage["status"] == "PASS"

    for chk in recon["reconciliation_checks"]:
        assert chk["status"] == "PASS", f"Failed check: {chk}"


def test_parquet_outputs_readable_and_verified(spark, config: PipelineConfig) -> None:
    verif_path = config.paths.reconciliation_dir / "parquet_verification.json"
    assert verif_path.exists()
    verif = json.loads(verif_path.read_text(encoding="utf-8"))
    expected_tables = {
        "clean_orders", "integrated_orders", "daily_revenue", "monthly_revenue",
        "product_performance", "customer_performance", "payment_summary", "delivery_summary",
    }
    assert expected_tables.issubset(set(verif.keys()))
    for name in expected_tables:
        meta = verif[name]
        assert meta["row_count_match"] is True
        df = spark.read.parquet(meta["path"])
        assert df.count() == meta["verified_rows"]


def test_sql_rankings_match_window_rankings(config: PipelineConfig) -> None:
    sql_verif_path = config.paths.sql_reports_dir / "sql_verification.json"
    assert sql_verif_path.exists()
    sql_verif = json.loads(sql_verif_path.read_text(encoding="utf-8"))
    assert sql_verif["top_10_products_sql_vs_df_match"] is True
    assert sql_verif["top_10_customers_sql_vs_df_match"] is True


def test_incremental_watermark_idempotency(config: PipelineConfig) -> None:
    state_path = config.paths.incremental_dir / "watermark_state.json"
    log_path = config.paths.incremental_dir / "batch_execution_log.json"
    assert state_path.exists() and log_path.exists()
    state = json.loads(state_path.read_text(encoding="utf-8"))
    batch_log = json.loads(log_path.read_text(encoding="utf-8"))
    assert state["idempotent_rerun_verified"] is True
    assert batch_log[-1]["rows_accepted_after_wm"] == 0
    assert batch_log[-1]["store_rows_after_merge"] == batch_log[-2]["store_rows_after_merge"]
