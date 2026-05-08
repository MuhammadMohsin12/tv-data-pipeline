"""Tests for the data quality checks module."""

import pytest
from pyspark.sql import Row

from src.quality_checks import DataQualityChecker, DataQualityError


@pytest.fixture
def clean_df(spark):
    """DataFrame with clean data."""
    data = [
        Row(broadcast_id="BC-001", channel="RTL", spend_eur=1000.0,
            impressions=500000, broadcast_date="2025-01-15"),
        Row(broadcast_id="BC-002", channel="ZDF", spend_eur=2000.0,
            impressions=800000, broadcast_date="2025-01-15"),
        Row(broadcast_id="BC-003", channel="ProSieben", spend_eur=1500.0,
            impressions=600000, broadcast_date="2025-01-16"),
    ]
    return spark.createDataFrame(data)


@pytest.fixture
def dirty_df(spark):
    """DataFrame with quality issues."""
    data = [
        Row(broadcast_id="BC-001", channel="RTL", spend_eur=1000.0,
            impressions=500000, broadcast_date="2025-01-15"),
        Row(broadcast_id="BC-001", channel="RTL", spend_eur=1000.0,
            impressions=500000, broadcast_date="2025-01-15"),
        Row(broadcast_id="BC-002", channel=None, spend_eur=-500.0,
            impressions=0, broadcast_date="2025-01-15"),
        Row(broadcast_id="BC-003", channel="", spend_eur=2000.0,
            impressions=800000, broadcast_date=None),
    ]
    return spark.createDataFrame(data)


def test_completeness_passes_clean_data(clean_df):
    """Completeness check should pass on clean data."""
    checker = DataQualityChecker(mode="warn")
    checker.check_completeness(clean_df, ["channel", "broadcast_id"])
    assert all(r.passed for r in checker.get_results())


def test_completeness_detects_nulls(dirty_df):
    """Completeness check should detect null/empty values."""
    checker = DataQualityChecker(mode="warn")
    checker.check_completeness(dirty_df, ["channel"], max_null_pct=0)
    results = checker.get_results()
    assert any(not r.passed for r in results)


def test_uniqueness_passes_clean_data(clean_df):
    """Uniqueness check should pass when no duplicates exist."""
    checker = DataQualityChecker(mode="warn")
    checker.check_uniqueness(clean_df, ["broadcast_id"])
    assert all(r.passed for r in checker.get_results())


def test_uniqueness_detects_duplicates(dirty_df):
    """Uniqueness check should detect duplicate broadcast_ids."""
    checker = DataQualityChecker(mode="warn")
    checker.check_uniqueness(dirty_df, ["broadcast_id"], max_dup_pct=0)
    results = checker.get_results()
    assert any(not r.passed for r in results)


def test_range_check_passes_valid_data(clean_df):
    """Range check should pass when all values are within bounds."""
    checker = DataQualityChecker(mode="warn")
    checker.check_range(clean_df, "spend_eur", min_val=0)
    assert all(r.passed for r in checker.get_results())


def test_range_check_detects_violations(dirty_df):
    """Range check should detect negative spend values."""
    checker = DataQualityChecker(mode="warn")
    checker.check_range(dirty_df, "spend_eur", min_val=0)
    results = checker.get_results()
    assert any(not r.passed for r in results)


def test_row_count_passes(clean_df):
    """Row count check should pass when above minimum."""
    checker = DataQualityChecker(mode="warn")
    checker.check_row_count(clean_df, min_rows=2)
    assert all(r.passed for r in checker.get_results())


def test_row_count_fails_below_minimum(clean_df):
    """Row count check should fail when below minimum."""
    checker = DataQualityChecker(mode="warn")
    checker.check_row_count(clean_df, min_rows=100)
    results = checker.get_results()
    assert any(not r.passed for r in results)


def test_strict_mode_raises_on_failure(dirty_df):
    """Strict mode should raise DataQualityError on critical failures."""
    checker = DataQualityChecker(mode="strict")
    checker.check_uniqueness(dirty_df, ["broadcast_id"], max_dup_pct=0)
    with pytest.raises(DataQualityError):
        checker.raise_if_failed()


def test_warn_mode_does_not_raise(dirty_df):
    """Warn mode should not raise even on failures."""
    checker = DataQualityChecker(mode="warn")
    checker.check_uniqueness(dirty_df, ["broadcast_id"], max_dup_pct=0)
    checker.raise_if_failed()  # should not raise


def test_summary_format(clean_df):
    """Summary should have correct structure."""
    checker = DataQualityChecker(mode="warn")
    checker.check_row_count(clean_df)
    checker.check_completeness(clean_df, ["channel"])
    summary = checker.get_summary()
    assert "total_checks" in summary
    assert "passed" in summary
    assert "failed" in summary
    assert "pass_rate" in summary
    assert "results" in summary
