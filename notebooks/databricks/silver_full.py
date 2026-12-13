# Databricks notebook source
# ruff: noqa: F821

from databricks_lakehouse.managed import (
    build_reconciled_metrics,
    require_single_batch,
    write_managed_delta,
)
from databricks_lakehouse.silver.process import metrics_to_dataframe
from databricks_lakehouse.silver.transform import (
    deduplicate_by_key,
    split_customers_by_quality,
    split_order_items_by_quality,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

if not catalog or not schema:
    raise ValueError("Catalog and schema are required.")

namespace = f"{catalog}.{schema}"

# COMMAND ----------

keys = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
    "shipments": "shipment_id",
}

datasets = {name: spark.table(f"{namespace}.bronze_{name}") for name in keys}

batch_id = require_single_batch(datasets)

quality_rules = {
    "customers": split_customers_by_quality,
    "order_items": split_order_items_by_quality,
}

metrics = []

# COMMAND ----------

for name, dataframe in datasets.items():
    input_count = dataframe.count()
    rejected = None

    if name in quality_rules:
        eligible, rejected = quality_rules[name](dataframe)
        rejected_count = rejected.count()
        eligible_count = eligible.count()
    else:
        eligible = dataframe
        rejected_count = 0
        eligible_count = input_count

    valid = deduplicate_by_key(eligible, keys[name])
    valid_count = valid.count()

    record = build_reconciled_metrics(
        dataset_name=name,
        batch_id=batch_id,
        input_count=input_count,
        eligible_count=eligible_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
    )

    write_managed_delta(
        valid,
        f"{namespace}.silver_{name}",
    )

    if rejected is not None:
        write_managed_delta(
            rejected,
            f"{namespace}.rejected_{name}",
        )

    metrics.append(record)

    print(record)

# COMMAND ----------

quality_dataframe = metrics_to_dataframe(spark, metrics)

write_managed_delta(
    quality_dataframe,
    f"{namespace}.quality_metrics",
)

print(f"Silver processing completed for batch {batch_id}")
