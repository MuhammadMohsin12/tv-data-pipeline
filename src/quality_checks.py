"""Reusable data quality framework for pipeline validation.

Provides composable quality checks that can be configured to
either warn or halt the pipeline based on severity.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import QUALITY_THRESHOLDS

logger = logging.getLogger(__name__)


@dataclass
class QualityCheckResult:
    """Result of a single data quality check."""
    check_name: str
    passed: bool
    metric_value: float
    threshold: float
    message: str
    severity: str = "error"
    timestamp: str = field(
        default_factory=lambda: datetime.utcnow().isoformat()
    )


class DataQualityChecker:
    """Composable data quality framework.

    Usage:
        checker = DataQualityChecker(mode="strict")
        checker.check_completeness(df, ["channel", "advertiser"])
        checker.check_uniqueness(df, ["broadcast_id"])
        checker.check_range(df, "spend_eur", min_val=0)
        results = checker.get_results()
        checker.raise_if_failed()
    """

    def __init__(self, mode: str = "strict"):
        """Initialize checker.

        Args:
            mode: 'strict' raises on failure, 'warn' logs only
        """
        self.mode = mode
        self.results: List[QualityCheckResult] = []

    def check_completeness(
        self, df: DataFrame, columns: List[str],
        max_null_pct: float = QUALITY_THRESHOLDS["max_null_percentage"]
    ) -> "DataQualityChecker":
        """Check null percentage in specified columns."""
        total_rows = df.count()
        if total_rows == 0:
            self.results.append(QualityCheckResult(
                check_name="completeness",
                passed=False,
                metric_value=0,
                threshold=max_null_pct,
                message="DataFrame is empty",
            ))
            return self

        for col in columns:
            null_count = df.filter(
                F.col(col).isNull() | (F.trim(F.col(col)) == "")
            ).count()
            null_pct = (null_count / total_rows) * 100

            passed = null_pct <= max_null_pct
            result = QualityCheckResult(
                check_name=f"completeness_{col}",
                passed=passed,
                metric_value=round(null_pct, 2),
                threshold=max_null_pct,
                message=(
                    f"Column '{col}': {null_pct:.2f}% nulls "
                    f"({'within' if passed else 'exceeds'} "
                    f"{max_null_pct}% threshold)"
                ),
            )
            self.results.append(result)
            log_fn = logger.info if passed else logger.warning
            log_fn(result.message)

        return self

    def check_uniqueness(
        self, df: DataFrame, columns: List[str],
        max_dup_pct: float = QUALITY_THRESHOLDS["max_duplicate_percentage"]
    ) -> "DataQualityChecker":
        """Check for duplicates on specified composite key."""
        total_rows = df.count()
        if total_rows == 0:
            return self

        distinct_rows = df.select(columns).distinct().count()
        dup_count = total_rows - distinct_rows
        dup_pct = (dup_count / total_rows) * 100

        passed = dup_pct <= max_dup_pct
        key_str = ", ".join(columns)
        result = QualityCheckResult(
            check_name=f"uniqueness_{key_str}",
            passed=passed,
            metric_value=round(dup_pct, 2),
            threshold=max_dup_pct,
            message=(
                f"Key [{key_str}]: {dup_count} duplicates ({dup_pct:.2f}%) "
                f"({'within' if passed else 'exceeds'} "
                f"{max_dup_pct}% threshold)"
            ),
        )
        self.results.append(result)
        log_fn = logger.info if passed else logger.warning
        log_fn(result.message)
        return self

    def check_range(
        self, df: DataFrame, column: str,
        min_val: Optional[float] = None,
        max_val: Optional[float] = None,
    ) -> "DataQualityChecker":
        """Check that numeric values fall within expected range."""
        total_rows = df.count()
        if total_rows == 0:
            return self

        conditions = []
        if min_val is not None:
            conditions.append(F.col(column) < min_val)
        if max_val is not None:
            conditions.append(F.col(column) > max_val)

        if not conditions:
            return self

        combined = conditions[0]
        for c in conditions[1:]:
            combined = combined | c

        violation_count = df.filter(combined).count()

        violation_pct = (violation_count / total_rows) * 100
        passed = violation_count == 0

        range_str = f"[{min_val}, {max_val}]"
        result = QualityCheckResult(
            check_name=f"range_{column}",
            passed=passed,
            metric_value=round(violation_pct, 2),
            threshold=0.0,
            message=(
                f"Column '{column}': {violation_count} values "
                f"outside range {range_str} ({violation_pct:.2f}%)"
            ),
            severity="warning" if violation_pct < 1.0 else "error",
        )
        self.results.append(result)
        log_fn = logger.info if passed else logger.warning
        log_fn(result.message)
        return self

    def check_freshness(
        self, df: DataFrame, date_column: str,
        max_staleness_days: int = QUALITY_THRESHOLDS["max_staleness_days"]
    ) -> "DataQualityChecker":
        """Check that data is not stale beyond threshold."""
        max_date_row = df.agg(F.max(F.col(date_column))).collect()[0][0]
        if max_date_row is None:
            self.results.append(QualityCheckResult(
                check_name=f"freshness_{date_column}",
                passed=False,
                metric_value=0,
                threshold=max_staleness_days,
                message=f"Column '{date_column}' has no valid dates",
            ))
            return self

        if isinstance(max_date_row, str):
            max_date = datetime.strptime(max_date_row, "%Y-%m-%d")
        else:
            max_date = datetime.combine(max_date_row, datetime.min.time())

        staleness = (datetime.utcnow() - max_date).days
        passed = staleness <= max_staleness_days

        result = QualityCheckResult(
            check_name=f"freshness_{date_column}",
            passed=passed,
            metric_value=staleness,
            threshold=max_staleness_days,
            message=(
                f"Data staleness: {staleness} days "
                f"({'within' if passed else 'exceeds'} "
                f"{max_staleness_days} day threshold)"
            ),
            severity="warning",
        )
        self.results.append(result)
        log_fn = logger.info if passed else logger.warning
        log_fn(result.message)
        return self

    def check_row_count(
        self, df: DataFrame,
        min_rows: int = QUALITY_THRESHOLDS["min_row_count"]
    ) -> "DataQualityChecker":
        """Check that DataFrame has minimum expected rows."""
        row_count = df.count()
        passed = row_count >= min_rows

        result = QualityCheckResult(
            check_name="row_count",
            passed=passed,
            metric_value=row_count,
            threshold=min_rows,
            message=(
                f"Row count: {row_count} "
                f"({'meets' if passed else 'below'} "
                f"minimum of {min_rows})"
            ),
        )
        self.results.append(result)
        log_fn = logger.info if passed else logger.warning
        log_fn(result.message)
        return self

    def get_results(self) -> List[QualityCheckResult]:
        """Return all check results."""
        return self.results

    def get_summary(self) -> dict:
        """Return summary of all checks."""
        total = len(self.results)
        passed = sum(1 for r in self.results if r.passed)
        failed = total - passed
        return {
            "total_checks": total,
            "passed": passed,
            "failed": failed,
            "pass_rate": round((passed / total) * 100, 1) if total > 0 else 0,
            "results": [
                {
                    "check": r.check_name,
                    "passed": r.passed,
                    "message": r.message,
                }
                for r in self.results
            ],
        }

    def raise_if_failed(self):
        """Raise exception if any critical checks failed in strict mode."""
        if self.mode != "strict":
            return

        critical_failures = [
            r for r in self.results
            if not r.passed and r.severity == "error"
        ]
        if critical_failures:
            messages = [f.message for f in critical_failures]
            raise DataQualityError(
                f"{len(critical_failures)} critical quality check(s) failed:\n"
                + "\n".join(f"  - {m}" for m in messages)
            )


class DataQualityError(Exception):
    """Raised when data quality checks fail in strict mode."""
    pass
