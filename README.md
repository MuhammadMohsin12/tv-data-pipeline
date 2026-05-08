# TV Advertising Data Pipeline

A production-ready PySpark ETL pipeline that processes TV advertising broadcast data, applies transformations, runs data quality checks, and produces analytics-ready datasets.

## Architecture

```
Raw Data (CSV/JSON)
    │
    ▼
[Ingestion Layer] ── src/ingestion.py
    │
    ▼
[Data Quality Checks] ── src/quality_checks.py
    │
    ▼
[Transformation Layer] ── src/transformations.py
    │   ├── Clean & Deduplicate
    │   ├── Enrich with Dimensions
    │   └── Aggregate Metrics
    │
    ▼
[Serving Layer] ── Parquet / Delta Tables
    │
    ▼
[Analytics Models] ── models/
    ├── daily_channel_performance.sql
    ├── advertiser_spend_summary.sql
    └── prime_time_analysis.sql
```

## Tech Stack

- **PySpark** – Large-scale data processing and transformations
- **Python** – Pipeline orchestration, data quality framework
- **SQL** – Analytics models and business logic
- **GitHub Actions** – CI/CD for linting, testing, and validation
- **Parquet** – Columnar storage for analytics-ready datasets

## Project Structure

```
tv-data-pipeline/
├── src/
│   ├── __init__.py
│   ├── ingestion.py          # Data source ingestion
│   ├── transformations.py    # Cleaning, enrichment, aggregation
│   ├── quality_checks.py     # Reusable data quality framework
│   ├── pipeline.py           # End-to-end pipeline orchestration
│   └── config.py             # Pipeline configuration
├── models/
│   ├── daily_channel_performance.sql
│   ├── advertiser_spend_summary.sql
│   └── prime_time_analysis.sql
├── tests/
│   ├── __init__.py
│   ├── test_ingestion.py
│   ├── test_transformations.py
│   └── test_quality_checks.py
├── data/
│   └── sample_broadcasts.csv
├── .github/
│   └── workflows/
│       └── ci.yml
├── requirements.txt
├── Makefile
└── README.md
```

## Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Generate sample data
python -m src.generate_sample_data

# Run the full pipeline
python -m src.pipeline

# Run tests
pytest tests/ -v

# Run linting
make lint
```

## Data Quality Framework

The pipeline includes a reusable data quality framework (`src/quality_checks.py`) that validates:

- **Completeness** – Null checks on critical columns
- **Uniqueness** – Duplicate detection on composite keys
- **Freshness** – Data recency validation
- **Range** – Value boundary checks (e.g., duration > 0, spend >= 0)
- **Referential Integrity** – Valid foreign key relationships

Quality check results are logged and can be configured to either warn or halt the pipeline.

## Analytics Models

SQL models in `models/` produce business-ready datasets:

- **daily_channel_performance** – Daily KPIs per channel (impressions, spend, CPM, avg duration)
- **advertiser_spend_summary** – Advertiser-level spend breakdown by genre and daypart
- **prime_time_analysis** – Prime time vs off-peak performance comparison

## CI/CD Pipeline

GitHub Actions workflow (`.github/workflows/ci.yml`) runs on every push and PR:

1. Linting (flake8)
2. Unit tests (pytest)
3. Data quality validation on sample data
4. Pipeline dry run

## Configuration

Pipeline behavior is controlled via `src/config.py`:

```python
PIPELINE_CONFIG = {
    "quality_check_mode": "strict",    # strict | warn
    "output_format": "parquet",         # parquet | delta
    "partitioning": ["broadcast_date"], # partition columns
    "dedup_keys": ["broadcast_id"],     # deduplication keys
}
```

## License

MIT
