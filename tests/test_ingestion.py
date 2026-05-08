"""Tests for the ingestion module."""

import os
import csv
import pytest
import tempfile

from src.ingestion import ingest_csv


@pytest.fixture
def sample_csv(tmp_path):
    """Create a temporary CSV file with sample data."""
    file_path = tmp_path / "test_broadcasts.csv"
    rows = [
        {
            "broadcast_id": "BC-000001",
            "channel": "RTL",
            "advertiser": "BMW",
            "broadcast_date": "2025-01-15",
            "start_time": "20:30:00",
            "duration_seconds": "30",
            "spend_eur": "15000.50",
            "impressions": "2500000",
            "genre": "entertainment",
            "region": "DACH",
        },
        {
            "broadcast_id": "BC-000002",
            "channel": "ProSieben",
            "advertiser": "Samsung",
            "broadcast_date": "2025-01-15",
            "start_time": "14:00:00",
            "duration_seconds": "20",
            "spend_eur": "8500.00",
            "impressions": "1200000",
            "genre": "movie",
            "region": "EU",
        },
    ]
    with open(file_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    return str(file_path)


def test_ingest_csv_returns_dataframe(spark, sample_csv):
    """Ingestion should return a valid DataFrame."""
    df = ingest_csv(spark, sample_csv)
    assert df is not None
    assert df.count() == 2


def test_ingest_csv_has_required_columns(spark, sample_csv):
    """Ingested DataFrame should have all required columns."""
    df = ingest_csv(spark, sample_csv)
    expected_columns = {
        "broadcast_id", "channel", "advertiser",
        "broadcast_date", "start_time", "duration_seconds",
        "spend_eur", "impressions", "genre"
    }
    assert expected_columns.issubset(set(df.columns))


def test_ingest_csv_correct_types(spark, sample_csv):
    """Ingested DataFrame should have correct data types."""
    df = ingest_csv(spark, sample_csv)
    schema = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    assert schema["duration_seconds"] == "int"
    assert schema["spend_eur"] == "double"
    assert schema["impressions"] == "int"
