"""
Refill transformation functions.

Pure functions that implement the core business logic for pharmacy refill
processing. Used by both the Silver/Gold Databricks notebooks (as imports)
and the unit-test suite (which runs against a local SparkSession).

Keeping this logic here — rather than inline in notebooks — makes it
independently testable without a Databricks workspace.
"""

from __future__ import annotations

import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def classify_refill_status(df: DataFrame) -> DataFrame:
    """
    Derive `refill_status` from refill timing fields.

    Rules (in priority order):
      1. is_new_rx = True                           → "new_rx"
      2. days_since_last_fill > days_supply + 7     → "late_refill"
      3. Otherwise                                  → "on_time"

    Parameters
    ----------
    df : DataFrame
        Must contain columns: patient_id, days_supply, days_since_last_fill, is_new_rx

    Returns
    -------
    DataFrame
        Input DataFrame with an additional `refill_status` StringType column.
    """
    return df.withColumn(
        "refill_status",
        F.when(F.col("is_new_rx"), F.lit("new_rx"))
         .when(
             F.col("days_since_last_fill") > F.col("days_supply") + 7,
             F.lit("late_refill"),
         )
         .otherwise(F.lit("on_time")),
    )


def compute_pdc(
    df: DataFrame,
    window_days: int = 90,
    as_of: datetime.date | None = None,
) -> DataFrame:
    """
    Compute Proportion of Days Covered (PDC) per patient / therapy area.

    PDC = distinct days covered by ≥1 active prescription ÷ window_days

    A PDC ≥ 0.80 is considered adherent (industry standard).

    Parameters
    ----------
    df : DataFrame
        Must contain columns: patient_id, therapy_area, event_ts (timestamp),
        days_supply (int).
    window_days : int
        Length of the rolling window in days (default 90).
    as_of : datetime.date, optional
        The "scoring date" — the right edge of the window. Defaults to today.

    Returns
    -------
    DataFrame
        One row per (patient_id, therapy_area) with columns:
        patient_id, therapy_area, days_covered, window_days, pdc, is_adherent,
        risk_segment, scored_at.
    """
    if as_of is None:
        as_of_col = F.current_date()
    else:
        as_of_col = F.lit(as_of)

    window_start = F.date_sub(as_of_col, window_days)

    # Derive coverage range for each refill.
    covered = (
        df
        .withColumn("coverage_start", F.col("event_ts").cast("date"))
        .withColumn("coverage_end", F.expr("date_add(coverage_start, days_supply)"))
        .filter(F.col("coverage_start") >= window_start)
    )

    # Explode each refill into one row per covered day, then deduplicate so
    # overlapping refills don't double-count.
    exploded = (
        covered
        .withColumn(
            "covered_day",
            F.explode(F.sequence(F.col("coverage_start"), F.col("coverage_end"))),
        )
        .filter(
            (F.col("covered_day") >= window_start) & (F.col("covered_day") <= as_of_col)
        )
        .select("patient_id", "therapy_area", "covered_day")
        .dropDuplicates(["patient_id", "therapy_area", "covered_day"])
    )

    scored = (
        exploded
        .groupBy("patient_id", "therapy_area")
        .agg(F.countDistinct("covered_day").alias("days_covered"))
        .withColumn("window_days", F.lit(window_days))
        .withColumn("pdc", F.round(F.col("days_covered") / F.col("window_days"), 4))
        .withColumn("is_adherent", F.col("pdc") >= 0.80)
        .withColumn(
            "risk_segment",
            F.when(F.col("pdc") >= 0.80, F.lit("adherent"))
             .when(F.col("pdc") >= 0.60, F.lit("at_risk"))
             .otherwise(F.lit("non_adherent")),
        )
        .withColumn("scored_at", F.current_timestamp())
    )

    return scored
