"""Shared utilities for managed Databricks Lakehouse tables."""

from pyspark.sql import DataFrame

from databricks_lakehouse.silver.process import build_quality_metrics


def require_single_batch(datasets: dict[str, DataFrame]) -> str:
    """Ensure all input datasets belong to the same ingestion batch."""
    batch_ids = set()

    for name, dataframe in datasets.items():
        rows = dataframe.select("_batch_id").distinct().limit(2).collect()

        if len(rows) != 1 or not rows[0]["_batch_id"]:
            raise ValueError(f"Invalid ingestion batch for {name}")

        batch_ids.add(rows[0]["_batch_id"])

    if len(batch_ids) != 1:
        raise ValueError("Input datasets belong to different ingestion batches.")

    return next(iter(batch_ids))


def write_managed_delta(dataframe: DataFrame, table_name: str) -> None:
    """Replace the contents of a managed Delta snapshot."""
    dataframe.write.mode("overwrite").format("delta").saveAsTable(table_name)


def build_reconciled_metrics(
    dataset_name: str,
    batch_id: str,
    input_count: int,
    eligible_count: int,
    valid_count: int,
    rejected_count: int,
) -> dict[str, object]:
    """Build quality metrics with explicit duplicate reconciliation."""
    if min(input_count, eligible_count, valid_count, rejected_count) < 0:
        raise ValueError("Record counts cannot be negative.")

    if input_count != eligible_count + rejected_count:
        raise ValueError(f"Quality reconciliation failed for {dataset_name}")

    if valid_count > eligible_count:
        raise ValueError(f"Invalid deduplication counts for {dataset_name}")

    metrics = build_quality_metrics(
        dataset_name=dataset_name,
        input_count=input_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
        batch_id=batch_id,
    )

    metrics["duplicate_records"] = eligible_count - valid_count

    return metrics
