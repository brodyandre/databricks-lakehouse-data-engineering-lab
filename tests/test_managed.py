"""Tests for managed Lakehouse quality reconciliation."""

import pytest

from databricks_lakehouse.managed import build_reconciled_metrics


def test_managed_quality_metrics() -> None:
    metrics = build_reconciled_metrics(
        dataset_name="customers",
        batch_id="test-batch",
        input_count=500,
        eligible_count=495,
        valid_count=495,
        rejected_count=5,
    )

    assert metrics["valid_records"] == 495
    assert metrics["rejected_records"] == 5
    assert metrics["duplicate_records"] == 0
    assert metrics["quality_rate"] == pytest.approx(0.99)


def test_managed_quality_tracks_duplicates() -> None:
    metrics = build_reconciled_metrics(
        dataset_name="customers",
        batch_id="test-batch",
        input_count=10,
        eligible_count=8,
        valid_count=7,
        rejected_count=2,
    )

    assert metrics["duplicate_records"] == 1
    assert metrics["quality_rate"] == pytest.approx(0.7)


@pytest.mark.parametrize(
    ("input_count", "eligible_count", "valid_count", "rejected_count"),
    [
        (10, 8, 8, 1),
        (10, 8, 9, 2),
        (-1, 0, 0, 0),
    ],
)
def test_invalid_quality_counts_are_rejected(
    input_count: int,
    eligible_count: int,
    valid_count: int,
    rejected_count: int,
) -> None:
    with pytest.raises(ValueError):
        build_reconciled_metrics(
            dataset_name="customers",
            batch_id="test-batch",
            input_count=input_count,
            eligible_count=eligible_count,
            valid_count=valid_count,
            rejected_count=rejected_count,
        )
