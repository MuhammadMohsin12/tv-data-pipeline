"""End-to-end pipeline orchestration for TV advertising data.

Chains ingestion, quality checks, transformation, and output
into a single, configurable pipeline run.
"""

import logging
import os
import sys
from datetime import datetime

from src.config import PIPELINE_CONFIG, SCHEMA_CONFIG
from src.ingestion import get_spark_session, ingest_csv
from src.quality_checks import DataQualityChecker
from src.transformations import (
    transform,
    aggregate_daily_channel,
    aggregate_advertiser_spend,
    aggregate_prime_time,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def run_quality_checks(df, mode="strict"):
    """Run the full suite of quality checks on raw data."""
    logger.info(f"Running quality checks (mode={mode})")

    checker = DataQualityChecker(mode=mode)
    checker.check_row_count(df)
    checker.check_completeness(
        df,
        columns=["broadcast_id", "channel", "advertiser", "broadcast_date"]
    )
    checker.check_uniqueness(df, columns=["broadcast_id"])
    checker.check_range(df, "duration_seconds", min_val=1)
    checker.check_range(df, "spend_eur", min_val=0)
    checker.check_range(df, "impressions", min_val=1)

    summary = checker.get_summary()
    logger.info(
        f"Quality checks complete: "
        f"{summary['passed']}/{summary['total_checks']} passed "
        f"({summary['pass_rate']}%)"
    )

    return checker


def write_output(df, name, output_path, partition_cols=None):
    """Write DataFrame to parquet with optional partitioning."""
    full_path = os.path.join(output_path, name)
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(partition_cols)
    writer.parquet(full_path)
    logger.info(f"Written {name} to {full_path}")


def run_pipeline(
    input_path=None,
    output_path=None,
    quality_mode=None,
):
    """Execute the full ETL pipeline.

    Args:
        input_path: Path to raw CSV data
        output_path: Base path for output datasets
        quality_mode: 'strict' or 'warn'
    """
    input_path = input_path or PIPELINE_CONFIG["input_path"]
    output_path = output_path or PIPELINE_CONFIG["output_path"]
    quality_mode = quality_mode or PIPELINE_CONFIG["quality_check_mode"]

    run_id = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    logger.info(f"Pipeline run started: {run_id}")
    logger.info(f"Input: {input_path} | Output: {output_path} | Mode: {quality_mode}")

    # step 1: initialize spark
    spark = get_spark_session("tv_ad_pipeline")
    logger.info("SparkSession initialized")

    # step 2: ingest raw data
    raw_df = ingest_csv(spark, input_path)

    # step 3: quality checks on raw data
    checker = run_quality_checks(raw_df, mode=quality_mode)

    if quality_mode == "strict":
        try:
            checker.raise_if_failed()
        except Exception as e:
            logger.error(f"Pipeline halted: {e}")
            spark.stop()
            raise

    # step 4: transform
    transformed_df = transform(raw_df)
    transformed_df.cache()

    # step 5: generate analytics datasets
    daily_channel = aggregate_daily_channel(transformed_df)
    advertiser_spend = aggregate_advertiser_spend(transformed_df)
    prime_time = aggregate_prime_time(transformed_df)

    # step 6: write outputs
    write_output(
        transformed_df, "cleaned_broadcasts",
        output_path, partition_cols=["broadcast_date"]
    )
    write_output(daily_channel, "daily_channel_performance", output_path)
    write_output(advertiser_spend, "advertiser_spend_summary", output_path)
    write_output(prime_time, "prime_time_analysis", output_path)

    # step 7: log summary
    logger.info("Pipeline outputs:")
    logger.info(f"  cleaned_broadcasts:        {transformed_df.count()} rows")
    logger.info(f"  daily_channel_performance:  {daily_channel.count()} rows")
    logger.info(f"  advertiser_spend_summary:   {advertiser_spend.count()} rows")
    logger.info(f"  prime_time_analysis:         {prime_time.count()} rows")
    logger.info(f"Pipeline run completed: {run_id}")

    spark.stop()
    return {
        "run_id": run_id,
        "quality_summary": checker.get_summary(),
        "output_path": output_path,
    }


if __name__ == "__main__":
    run_pipeline()
