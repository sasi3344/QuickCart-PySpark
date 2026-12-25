"""Shared pytest fixtures for QuickCart PySpark unit & integration tests."""

from __future__ import annotations

import pytest

from src.config import PipelineConfig
from src.spark_session import create_spark_session


@pytest.fixture(scope="session")
def config() -> PipelineConfig:
    cfg = PipelineConfig(batch_id="pytest_suite")
    cfg.spark.enable_ui = False
    cfg.spark.shuffle_partitions = 4
    return cfg


@pytest.fixture(scope="session")
def spark(config: PipelineConfig):
    session = create_spark_session(config.spark, app_name_override="QuickCart_Pytest")
    yield session
    session.stop()
