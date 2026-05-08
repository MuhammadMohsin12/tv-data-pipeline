"""Data ingestion module for TV advertising broadcast data."""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, DateType
)

from src.config import SCHEMA_CONFIG

logger = logging.getLogger(__name__)


BROADCAST_SCHEMA = StructType([
    StructField("broadcast_id", StringType(), nullable=False),
    StructField("channel", StringType(), nullable=True),
    StructField("advertiser", StringType(), nullable=True),
    StructField("broadcast_date", StringType(), nullable=True),
    StructField("start_time", StringType(), nullable=True),
    StructField("duration_seconds", IntegerType(), nullable=True),
    StructField("spend_eur", DoubleType(), nullable=True),
    StructField("impressions", IntegerType(), nullable=True),
    StructField("genre", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
])


def get_spark_session(app_name="tv_ad_pipeline"):
    """Create or retrieve a SparkSession with optimized config."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.session.timeZone", "Europe/Berlin")
        .getOrCreate()
    )


def ingest_csv(spark: SparkSession, file_path: str) -> DataFrame:
    """Ingest raw CSV broadcast data with schema enforcement.

    Args:
        spark: Active SparkSession
        file_path: Path to the CSV file

    Returns:
        DataFrame with enforced schema

    Raises:
        FileNotFoundError: If the input file does not exist
        ValueError: If required columns are missing
    """
    logger.info(f"Ingesting data from {file_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(BROADCAST_SCHEMA)
        .csv(file_path)
    )

    row_count = df.count()
    logger.info(f"Ingested {row_count} rows from {file_path}")

    actual_columns = set(df.columns)
    required_columns = set(SCHEMA_CONFIG["required_columns"])
    missing = required_columns - actual_columns
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    return df


def ingest_json(spark: SparkSession, file_path: str) -> DataFrame:
    """Ingest raw JSON broadcast data with schema enforcement.

    Args:
        spark: Active SparkSession
        file_path: Path to the JSON file

    Returns:
        DataFrame with enforced schema
    """
    logger.info(f"Ingesting JSON data from {file_path}")

    df = (
        spark.read
        .schema(BROADCAST_SCHEMA)
        .json(file_path)
    )

    row_count = df.count()
    logger.info(f"Ingested {row_count} rows from {file_path}")

    return df
