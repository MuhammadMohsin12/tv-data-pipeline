"""Shared test fixtures for pipeline tests."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create a shared SparkSession for all tests."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("tv_ad_pipeline_tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "Europe/Berlin")
        .getOrCreate()
    )
    yield session
    session.stop()
