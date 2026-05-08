"""Tests for the transformations module."""

import pytest
from pyspark.sql import Row

from src.transformations import (
    deduplicate,
    clean_broadcasts,
    enrich_with_daypart,
    compute_cpm,
    aggregate_daily_channel,
    transform,
)


@pytest.fixture
def raw_broadcasts(spark):
    """Create a sample raw broadcasts DataFrame."""
    data = [
        Row(
            broadcast_id="BC-001", channel="RTL", advertiser="BMW",
            broadcast_date="2025-01-15", start_time="20:30:00",
            duration_seconds=30, spend_eur=15000.0, impressions=2500000,
            genre="entertainment", region="DACH"
        ),
        Row(
            broadcast_id="BC-002", channel="ProSieben", advertiser="Samsung",
            broadcast_date="2025-01-15", start_time="10:00:00",
            duration_seconds=20, spend_eur=8500.0, impressions=1200000,
            genre="movie", region="EU"
        ),
        Row(
            broadcast_id="BC-003", channel="ZDF", advertiser="Lidl",
            broadcast_date="2025-01-16", start_time="06:30:00",
            duration_seconds=15, spend_eur=3200.0, impressions=800000,
            genre="news", region="DACH"
        ),
    ]
    return spark.createDataFrame(data)


@pytest.fixture
def dirty_broadcasts(spark):
    """Create a DataFrame with dirty data for cleaning tests."""
    data = [
        Row(
            broadcast_id="BC-001", channel="RTL", advertiser="BMW",
            broadcast_date="2025-01-15", start_time="20:30:00",
            duration_seconds=30, spend_eur=15000.0, impressions=2500000,
            genre="entertainment", region="DACH"
        ),
        Row(
            broadcast_id="BC-002", channel="", advertiser="Samsung",
            broadcast_date="2025-01-15", start_time="10:00:00",
            duration_seconds=20, spend_eur=8500.0, impressions=1200000,
            genre="movie", region="EU"
        ),
        Row(
            broadcast_id="BC-003", channel="ZDF", advertiser="Lidl",
            broadcast_date="2025-01-16", start_time="06:30:00",
            duration_seconds=0, spend_eur=3200.0, impressions=800000,
            genre="news", region="DACH"
        ),
        Row(
            broadcast_id="BC-004", channel="VOX", advertiser="Aldi",
            broadcast_date="2025-01-16", start_time="22:00:00",
            duration_seconds=30, spend_eur=-500.0, impressions=600000,
            genre="series", region="DACH"
        ),
    ]
    return spark.createDataFrame(data)


def test_deduplicate_removes_exact_duplicates(spark):
    """Deduplication should remove rows with same broadcast_id."""
    data = [
        Row(broadcast_id="BC-001", channel="RTL", advertiser="BMW",
            broadcast_date="2025-01-15", start_time="20:30:00",
            duration_seconds=30, spend_eur=15000.0, impressions=2500000,
            genre="entertainment", region="DACH"),
        Row(broadcast_id="BC-001", channel="RTL", advertiser="BMW",
            broadcast_date="2025-01-15", start_time="20:30:00",
            duration_seconds=30, spend_eur=15000.0, impressions=2500000,
            genre="entertainment", region="DACH"),
    ]
    df = spark.createDataFrame(data)
    result = deduplicate(df, keys=["broadcast_id"])
    assert result.count() == 1


def test_clean_removes_invalid_rows(dirty_broadcasts):
    """Cleaning should remove rows with empty channels, zero duration, negative spend."""
    result = clean_broadcasts(dirty_broadcasts)
    assert result.count() == 1
    assert result.collect()[0]["broadcast_id"] == "BC-001"


def test_enrich_daypart_prime_time(raw_broadcasts):
    """20:30 should be classified as prime_time."""
    result = enrich_with_daypart(raw_broadcasts)
    row = result.filter(result.broadcast_id == "BC-001").collect()[0]
    assert row["daypart"] == "prime_time"


def test_enrich_daypart_morning(raw_broadcasts):
    """10:00 should be classified as morning."""
    result = enrich_with_daypart(raw_broadcasts)
    row = result.filter(result.broadcast_id == "BC-002").collect()[0]
    assert row["daypart"] == "morning"


def test_enrich_daypart_early_morning(raw_broadcasts):
    """06:30 should be classified as early_morning."""
    result = enrich_with_daypart(raw_broadcasts)
    row = result.filter(result.broadcast_id == "BC-003").collect()[0]
    assert row["daypart"] == "early_morning"


def test_compute_cpm(raw_broadcasts):
    """CPM should be (spend / impressions) * 1000."""
    result = compute_cpm(raw_broadcasts)
    row = result.filter(result.broadcast_id == "BC-001").collect()[0]
    expected_cpm = round((15000.0 / 2500000) * 1000, 2)
    assert row["cpm"] == expected_cpm


def test_aggregate_daily_channel(raw_broadcasts):
    """Daily channel aggregation should group correctly."""
    enriched = enrich_with_daypart(raw_broadcasts)
    enriched = compute_cpm(enriched)
    result = aggregate_daily_channel(enriched)

    jan15_rtl = result.filter(
        (result.broadcast_date == "2025-01-15") & (result.channel == "RTL")
    ).collect()
    assert len(jan15_rtl) == 1
    assert jan15_rtl[0]["broadcast_count"] == 1


def test_full_transform_chain(raw_broadcasts):
    """Full transform should produce enriched, clean data."""
    result = transform(raw_broadcasts)
    assert "daypart" in result.columns
    assert "cpm" in result.columns
    assert "processed_at" in result.columns
    assert result.count() == 3
