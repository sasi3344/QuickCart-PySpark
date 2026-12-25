"""
SparkSession factory tailored for QuickCart on Windows & Linux.

Automatically handles two real-world Windows setup issues discovered during
environment inspection:
  1. Stale/missing JAVA_HOME (falls back to an existing JDK 21/17 installation).
  2. Missing HADOOP_HOME / winutils.exe (attaches the self-contained pure-Java
     `tools/win-local-fs.jar` shim so native Spark Parquet/partitioned writes
     succeed locally without downloading external executables).

Also sets PYSPARK_PYTHON / PYSPARK_DRIVER_PYTHON to the active interpreter so
PySpark workers never accidentally invoke the Windows Store Python stub.
"""

from __future__ import annotations

import logging
import os
import platform
import sys
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession

from src.config import PROJECT_ROOT, SparkConfig

logger = logging.getLogger("quickcart.spark_session")


def _configure_runtime_env(cfg: SparkConfig) -> None:
    """Fix JAVA_HOME and PYSPARK_PYTHON in-process before launching the JVM."""
    current_java = os.environ.get("JAVA_HOME", "")
    if not current_java or not Path(current_java).exists():
        for candidate in cfg.preferred_java_homes:
            if candidate and Path(candidate).exists():
                os.environ["JAVA_HOME"] = candidate
                # Ensure bin/java is first on PATH for PySpark launcher
                java_bin = str(Path(candidate) / "bin")
                if java_bin not in os.environ.get("PATH", ""):
                    os.environ["PATH"] = java_bin + os.pathsep + os.environ.get("PATH", "")
                logger.info("Configured JAVA_HOME=%s", candidate)
                break

    python_exe = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_exe


def _find_windows_fs_shim() -> Optional[Path]:
    """Locate the compiled pure-Java Windows local filesystem shim JAR."""
    jar = PROJECT_ROOT / "tools" / "win-local-fs.jar"
    return jar if jar.exists() else None


def create_spark_session(
    cfg: Optional[SparkConfig] = None,
    app_name_override: Optional[str] = None,
) -> SparkSession:
    """
    Create and configure a reusable SparkSession for QuickCart workloads.

    Key Spark SQL configurations:
      - `spark.sql.shuffle.partitions`: lowered from default 200 to 8 for local
        workstation performance (avoids 200 tiny tasks on ~100k rows).
      - `spark.sql.adaptive.enabled`: enables Adaptive Query Execution (AQE)
        to dynamically coalesce shuffle partitions and optimise joins at runtime.
      - `spark.sql.autoBroadcastJoinThreshold`: 10 MB for small master tables.
      - `spark.sql.session.timeZone`: UTC for deterministic date parsing.
    """
    if cfg is None:
        cfg = SparkConfig()

    _configure_runtime_env(cfg)

    builder = (
        SparkSession.builder
        .appName(app_name_override or cfg.app_name)
        .master(cfg.master)
        .config("spark.driver.memory", cfg.driver_memory)
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", cfg.auto_broadcast_join_threshold)
        .config("spark.sql.session.timeZone", cfg.timezone)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "true" if cfg.enable_ui else "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )

    # On Windows without HADOOP_HOME / winutils.exe, use our pure-Java FS shim
    hadoop_home = os.environ.get("HADOOP_HOME", "")
    winutils_present = bool(hadoop_home and (Path(hadoop_home) / "bin" / "winutils.exe").exists())
    if platform.system() == "Windows" and not winutils_present:
        shim_jar = _find_windows_fs_shim()
        if shim_jar is not None:
            builder = (
                builder
                .config("spark.driver.extraClassPath", str(shim_jar))
                .config("spark.hadoop.fs.file.impl", "com.quickcart.fs.NoPermissionRawLocalFileSystem")
                .config("spark.hadoop.fs.file.impl.disable.cache", "true")
                .config("spark.hadoop.io.native.lib.available", "false")
            )
            logger.info("Windows local FS shim active: %s", shim_jar)
        else:
            logger.warning(
                "HADOOP_HOME not set and tools/win-local-fs.jar not found; Parquet writes may fail on Windows."
            )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(cfg.log_level)

    logger.info(
        "SparkSession created | app=%s | spark=%s | master=%s | ui=%s",
        spark.sparkContext.appName,
        spark.version,
        spark.sparkContext.master,
        spark.sparkContext.uiWebUrl,
    )
    return spark
