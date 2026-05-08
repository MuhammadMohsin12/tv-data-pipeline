"""Transformation module for TV advertising broadcast data.

Handles cleaning, deduplication, enrichment, and aggregation
of raw broadcast data into analytics-ready datasets.
"""

import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.config import DAYPART_MAPPING, PIPELINE_CONFIG

logger = logging.getLogger(__name__)


def deduplicate(df: DataFrame, keys: list = None) -> DataFrame:
    """Remove exact duplicates based on composite key.

    Args:
        df: Input DataFrame
        keys: Columns forming the deduplication key.
              Defaults to config dedup_keys.

    Returns:
        Deduplicated DataFrame
    """
    keys = keys or PIPELINE_CONFIG["dedup_keys"]
    before = df.count()
    df_deduped = df.dropDuplicates(keys)
    after = df_deduped.count()
    logger.info(f"Deduplication: {before} -> {after} rows ({before - after} removed)")
    return df_deduped


def clean_broadcasts(df: DataFrame) -> DataFrame:
    """Clean and standardize raw broadcast data.

    - Trims whitespace from string columns
    - Removes rows with empty broadcast_id or channel
    - Casts broadcast_date to date type
    - Filters out invalid numeric values
    """
    logger.info("Cleaning broadcast data")

    string_columns = [
        "broadcast_id", "channel", "advertiser",
        "genre", "region", "start_time"
    ]

    for col_name in string_columns:
        df = df.withColumn(col_name, F.trim(F.col(col_name)))

    df = (
        df
        .filter(
            (F.col("broadcast_id").isNotNull())
            & (F.col("broadcast_id") != "")
            & (F.col("channel").isNotNull())
            & (F.col("channel") != "")
        )
        .withColumn("broadcast_date", F.to_date(F.col("broadcast_date"), "yyyy-MM-dd"))
        .filter(F.col("broadcast_date").isNotNull())
        .filter(F.col("duration_seconds") > 0)
        .filter(F.col("spend_eur") >= 0)
        .filter(F.col("impressions") > 0)
    )

    logger.info(f"Cleaned data: {df.count()} rows remaining")
    return df


def enrich_with_daypart(df: DataFrame) -> DataFrame:
    """Add daypart classification based on broadcast start time.

    Dayparts:
        early_morning: 05:00 - 09:00
        morning:       09:00 - 12:00
        afternoon:     12:00 - 17:00
        prime_time:    17:00 - 23:00
        late_night:    23:00 - 05:00
    """
    logger.info("Enriching with daypart classification")

    df = df.withColumn("hour", F.hour(F.col("start_time").cast("timestamp")))

    # handle start_time as HH:mm:ss string
    df = df.withColumn(
        "hour",
        F.substring(F.col("start_time"), 1, 2).cast("int")
    )

    daypart_expr = (
        F.when((F.col("hour") >= 5) & (F.col("hour") < 9), F.lit("early_morning"))
        .when((F.col("hour") >= 9) & (F.col("hour") < 12), F.lit("morning"))
        .when((F.col("hour") >= 12) & (F.col("hour") < 17), F.lit("afternoon"))
        .when((F.col("hour") >= 17) & (F.col("hour") < 23), F.lit("prime_time"))
        .otherwise(F.lit("late_night"))
    )

    df = df.withColumn("daypart", daypart_expr)
    return df


def compute_cpm(df: DataFrame) -> DataFrame:
    """Compute Cost Per Mille (CPM) metric.

    CPM = (spend / impressions) * 1000
    """
    logger.info("Computing CPM metrics")
    df = df.withColumn(
        "cpm",
        F.round((F.col("spend_eur") / F.col("impressions")) * 1000, 2)
    )
    return df


def add_processing_metadata(df: DataFrame) -> DataFrame:
    """Add pipeline processing metadata columns."""
    df = (
        df
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("pipeline_version", F.lit("1.0.0"))
    )
    return df


def aggregate_daily_channel(df: DataFrame) -> DataFrame:
    """Aggregate broadcast data to daily channel level.

    Produces:
        - total_spend, total_impressions
        - avg_cpm, avg_duration
        - broadcast_count
        - unique_advertisers
    """
    logger.info("Aggregating daily channel performance")

    return (
        df.groupBy("broadcast_date", "channel")
        .agg(
            F.round(F.sum("spend_eur"), 2).alias("total_spend"),
            F.sum("impressions").alias("total_impressions"),
            F.round(F.avg("cpm"), 2).alias("avg_cpm"),
            F.round(F.avg("duration_seconds"), 1).alias("avg_duration"),
            F.count("broadcast_id").alias("broadcast_count"),
            F.countDistinct("advertiser").alias("unique_advertisers"),
        )
        .orderBy("broadcast_date", "channel")
    )


def aggregate_advertiser_spend(df: DataFrame) -> DataFrame:
    """Aggregate spend by advertiser, genre, and daypart."""
    logger.info("Aggregating advertiser spend summary")

    return (
        df.groupBy("advertiser", "genre", "daypart")
        .agg(
            F.round(F.sum("spend_eur"), 2).alias("total_spend"),
            F.sum("impressions").alias("total_impressions"),
            F.round(F.avg("cpm"), 2).alias("avg_cpm"),
            F.count("broadcast_id").alias("broadcast_count"),
        )
        .orderBy(F.desc("total_spend"))
    )


def aggregate_prime_time(df: DataFrame) -> DataFrame:
    """Compare prime time vs off-peak performance."""
    logger.info("Aggregating prime time analysis")

    df = df.withColumn(
        "is_prime_time",
        F.when(F.col("daypart") == "prime_time", F.lit("prime_time"))
        .otherwise(F.lit("off_peak"))
    )

    return (
        df.groupBy("channel", "is_prime_time")
        .agg(
            F.round(F.sum("spend_eur"), 2).alias("total_spend"),
            F.sum("impressions").alias("total_impressions"),
            F.round(F.avg("cpm"), 2).alias("avg_cpm"),
            F.count("broadcast_id").alias("broadcast_count"),
        )
        .orderBy("channel", "is_prime_time")
    )


def transform(df: DataFrame) -> DataFrame:
    """Run the full transformation chain on raw broadcast data.

    Pipeline:
        deduplicate -> clean -> enrich daypart -> compute CPM -> add metadata

    Returns:
        Fully transformed, analytics-ready DataFrame
    """
    logger.info("Starting transformation pipeline")

    df = deduplicate(df)
    df = clean_broadcasts(df)
    df = enrich_with_daypart(df)
    df = compute_cpm(df)
    df = add_processing_metadata(df)

    logger.info(f"Transformation complete: {df.count()} rows")
    return df
