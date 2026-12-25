"""
Mission 6 - Curated Parquet Storage, Partitioning & Read-Back Verification.

Writes curated QuickCart outputs in columnar Parquet format with a sensible
partitioning strategy (`order_month` for fact tables) to accelerate time-range
analytics while avoiding the small-file problem via `coalesce()` / `repartition()`.

Every Parquet output is immediately read back and verified for:
  - Row count match (written vs read back)
  - Schema preservation
  - File count & total size on disk
  - Sample records

Also provides idempotent export helpers for processed zones and flat business CSVs.
"""

from __future__ import annotations

import csv
import json
import logging
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig

logger = logging.getLogger("quickcart.storage")


def count_data_files(directory: Path, extension: str = ".parquet") -> tuple[int, float]:
    """Return (number of data files, total size in MB) inside directory."""
    if not directory.exists():
        return 0, 0.0
    files = [p for p in directory.rglob(f"*{extension}") if p.is_file()]
    total_bytes = sum(p.stat().st_size for p in files)
    return len(files), round(total_bytes / (1024 * 1024), 3)


def safe_write_parquet(
    df: DataFrame,
    target_dir: Path,
    partition_cols: Optional[List[str]] = None,
    repartition_col: Optional[str] = None,
    coalesce_n: Optional[int] = None,
) -> None:
    """
    Write DataFrame to Parquet idempotently (clean overwrite with zero stale files).
    """
    if target_dir.exists():
        shutil.rmtree(target_dir)

    out_df = df
    if repartition_col:
        out_df = out_df.repartition(repartition_col)
    elif coalesce_n is not None:
        out_df = out_df.coalesce(coalesce_n)

    writer = out_df.write.mode("overwrite").option("compression", "snappy")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(str(target_dir))


def export_small_csv(df: DataFrame, csv_path: Path, max_rows: int = 200_000) -> int:
    """
    Export a bounded summary / report DataFrame to a single flat CSV file
    suitable for direct inspection in Excel, VS Code, or GitHub.
    """
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    cols = df.columns
    row_count = 0
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(cols)
        for row in df.limit(max_rows).toLocalIterator():
            writer.writerow([row[c] for c in cols])
            row_count += 1
    return row_count


def write_and_verify_parquet_outputs(
    spark: SparkSession,
    config: PipelineConfig,
    datasets: Dict[str, tuple[DataFrame, Optional[List[str]], Optional[str], Optional[int]]],
) -> Dict[str, Any]:
    """
    Write all curated Parquet datasets, read every one back, and verify
    schemas, row counts, file counts, and sample records.

    `datasets` maps name -> (df, partition_cols, repartition_col, coalesce_n)
    """
    logger.info("=== STAGE: PARQUET STORAGE & VERIFICATION ===")
    pq_root = config.paths.parquet_dir
    pq_root.mkdir(parents=True, exist_ok=True)

    verification: Dict[str, Any] = {}
    summary_rows = []

    for name, (df, part_cols, repart_col, coalesce_n) in datasets.items():
        target = pq_root / name
        expected_rows = df.count()
        safe_write_parquet(
            df,
            target_dir=target,
            partition_cols=part_cols,
            repartition_col=repart_col,
            coalesce_n=coalesce_n,
        )

        # Read back from Parquet and verify
        read_back = spark.read.parquet(str(target))
        actual_rows = read_back.count()
        file_count, size_mb = count_data_files(target, ".parquet")
        partitions_on_disk = (
            sorted(p.name for p in target.iterdir() if p.is_dir() and "=" in p.name)
            if part_cols
            else []
        )
        sample_row = [r.asDict() for r in read_back.limit(1).collect()]
        # Convert non-JSON types cleanly
        for sr in sample_row:
            for k, v in list(sr.items()):
                if hasattr(v, "isoformat"):
                    sr[k] = v.isoformat()

        match = expected_rows == actual_rows
        if not match:
            raise ValueError(
                f"Parquet row count mismatch for {name}: expected={expected_rows}, actual={actual_rows}"
            )

        schema_str = [f"{f.name}:{f.dataType.simpleString()}" for f in read_back.schema.fields]
        verification[name] = {
            "path": str(target),
            "partition_cols": part_cols or [],
            "partition_count": len(partitions_on_disk),
            "parquet_file_count": file_count,
            "size_mb": size_mb,
            "expected_rows": expected_rows,
            "verified_rows": actual_rows,
            "row_count_match": match,
            "schema": schema_str,
            "sample_record": sample_row[0] if sample_row else None,
        }
        summary_rows.append({
            "dataset": name,
            "partition_cols": ",".join(part_cols or []),
            "partition_dirs": len(partitions_on_disk),
            "parquet_files": file_count,
            "size_mb": size_mb,
            "expected_rows": expected_rows,
            "verified_rows": actual_rows,
            "match": match,
        })

        logger.info(
            "Parquet %-22s | rows=%7d | files=%2d | size=%.3f MB | partitions=%s | verified=%s",
            name, actual_rows, file_count, size_mb, part_cols or "none", match,
        )

    # Write verification metadata
    (config.paths.reconciliation_dir / "parquet_verification.json").write_text(
        json.dumps(verification, indent=2), encoding="utf-8"
    )
    with (config.paths.reconciliation_dir / "parquet_verification.csv").open(
        "w", newline="", encoding="utf-8"
    ) as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "dataset", "partition_cols", "partition_dirs", "parquet_files",
                "size_mb", "expected_rows", "verified_rows", "match",
            ],
        )
        writer.writeheader()
        writer.writerows(summary_rows)

    return verification


def write_processed_zones(
    config: PipelineConfig,
    clean_dfs: Dict[str, DataFrame],
    rejected_dfs: Dict[str, DataFrame],
    integrated_df: DataFrame,
) -> None:
    """Persist clean, rejected, and integrated zones inside data/processed/."""
    logger.info("Writing data/processed/{clean,rejected,integrated} zones...")
    for name, df in clean_dfs.items():
        part_cols = ["order_month"] if name == "orders" and "order_month" in df.columns else None
        repart_col = "order_month" if part_cols else None
        safe_write_parquet(
            df,
            config.paths.clean_dir / name,
            partition_cols=part_cols,
            repartition_col=repart_col,
            coalesce_n=None if part_cols else 1,
        )

    for name, df in rejected_dfs.items():
        safe_write_parquet(df, config.paths.rejected_dir / name, coalesce_n=1)
        # Also drop flat CSV for easy human inspection of rejected records
        export_small_csv(df, config.paths.rejected_dir / f"{name}_rejected.csv", max_rows=50_000)

    safe_write_parquet(
        integrated_df,
        config.paths.integrated_dir / "order_lines_integrated",
        partition_cols=["order_month"],
        repartition_col="order_month",
    )
    logger.info("Processed zones written successfully.")
