"""Pipeline configuration for TV advertising data pipeline."""

import os

PIPELINE_CONFIG = {
    "quality_check_mode": os.getenv("QUALITY_CHECK_MODE", "strict"),
    "output_format": os.getenv("OUTPUT_FORMAT", "parquet"),
    "partitioning": ["broadcast_date"],
    "dedup_keys": ["broadcast_id"],
    "input_path": os.getenv("INPUT_PATH", "data/sample_broadcasts.csv"),
    "output_path": os.getenv("OUTPUT_PATH", "output/"),
}

QUALITY_THRESHOLDS = {
    "max_null_percentage": 5.0,
    "max_duplicate_percentage": 1.0,
    "min_row_count": 10,
    "max_staleness_days": 7,
}

SCHEMA_CONFIG = {
    "required_columns": [
        "broadcast_id",
        "channel",
        "advertiser",
        "broadcast_date",
        "start_time",
        "duration_seconds",
        "spend_eur",
        "impressions",
        "genre",
    ],
    "numeric_columns": ["duration_seconds", "spend_eur", "impressions"],
    "date_columns": ["broadcast_date"],
}

DAYPART_MAPPING = {
    "early_morning": (5, 9),
    "morning": (9, 12),
    "afternoon": (12, 17),
    "prime_time": (17, 23),
    "late_night": (23, 5),
}
