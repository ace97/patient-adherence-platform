"""Unit tests for refill enrichment transformations.

These tests run against a local SparkSession so they're fast and don't require
a Databricks workspace. The same transformation functions are imported and
tested here that the Bronze/Silver notebooks call - the notebooks are thin
wrappers around the functions in `src/transformations/`.
"""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.transformations.refills import classify_refill_status, compute_pdc


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("adherence-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_classify_refill_status_on_time(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("PAT-1", 30, 28, False)],
        ["patient_id", "days_supply", "days_since_last_fill", "is_new_rx"],
    )
    result = classify_refill_status(df).select("refill_status").collect()
    assert result[0].refill_status == "on_time"


def test_classify_refill_status_late(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("PAT-1", 30, 45, False)],
        ["patient_id", "days_supply", "days_since_last_fill", "is_new_rx"],
    )
    result = classify_refill_status(df).select("refill_status").collect()
    assert result[0].refill_status == "late_refill"


def test_classify_refill_status_new_rx(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("PAT-1", 30, 0, True)],
        ["patient_id", "days_supply", "days_since_last_fill", "is_new_rx"],
    )
    result = classify_refill_status(df).select("refill_status").collect()
    assert result[0].refill_status == "new_rx"


def test_compute_pdc_perfect_adherence(spark: SparkSession) -> None:
    """A patient with continuous coverage should have PDC == 1.0."""
    df = spark.createDataFrame(
        [
            ("PAT-1", "Cardiology", datetime(2024, 1, 1),  30),
            ("PAT-1", "Cardiology", datetime(2024, 1, 31), 30),
            ("PAT-1", "Cardiology", datetime(2024, 3, 1),  30),
        ],
        ["patient_id", "therapy_area", "event_ts", "days_supply"],
    )
    result = compute_pdc(df, window_days=90, as_of=datetime(2024, 3, 31).date()).collect()
    assert result[0].pdc == pytest.approx(1.0, abs=0.05)
    assert result[0].is_adherent is True


def test_compute_pdc_non_adherent(spark: SparkSession) -> None:
    """One refill out of three needed should yield PDC ~0.33."""
    df = spark.createDataFrame(
        [("PAT-2", "Cardiology", datetime(2024, 1, 1), 30)],
        ["patient_id", "therapy_area", "event_ts", "days_supply"],
    )
    result = compute_pdc(df, window_days=90, as_of=datetime(2024, 3, 31).date()).collect()
    assert result[0].pdc < 0.5
    assert result[0].is_adherent is False
