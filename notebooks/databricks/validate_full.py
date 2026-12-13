# Databricks notebook source
# ruff: noqa: F821

from math import isclose

from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

if not catalog or not schema:
    raise ValueError("Catalog and schema are required.")

namespace = f"{catalog}.{schema}"

# COMMAND ----------

expected_counts = {
    "bronze_customers": 500,
    "bronze_products": 100,
    "bronze_orders": 2000,
    "bronze_order_items": 5930,
    "bronze_payments": 2000,
    "bronze_shipments": 1814,
    "silver_customers": 495,
    "silver_products": 100,
    "silver_orders": 2000,
    "silver_order_items": 5871,
    "silver_payments": 2000,
    "silver_shipments": 1814,
    "rejected_customers": 5,
    "rejected_order_items": 59,
    "gold_order_revenue": 1598,
    "gold_product_revenue": 100,
    "gold_category_revenue": 6,
    "gold_customer_revenue": 476,
    "gold_business_kpis": 1,
}

batch_ids = set()

for name, expected in expected_counts.items():
    rows = spark.table(f"{namespace}.{name}").groupBy("_batch_id").count().collect()

    if len(rows) != 1 or not rows[0]["_batch_id"]:
        raise ValueError(f"Invalid batch metadata: {name}")

    actual = rows[0]["count"]
    batch_ids.add(rows[0]["_batch_id"])

    if actual != expected:
        raise ValueError(f"{name}: expected {expected}, got {actual}")

    print(f"PASS: {name} = {actual}")

if len(batch_ids) != 1:
    raise ValueError("Inconsistent batch IDs across Lakehouse tables.")

batch_id = next(iter(batch_ids))

# COMMAND ----------

metrics = spark.table(f"{namespace}.quality_metrics").collect()

if len(metrics) != 6:
    raise ValueError("Expected six quality metrics records.")

expected_rejected = {
    "customers": 5,
    "order_items": 59,
    "products": 0,
    "orders": 0,
    "payments": 0,
    "shipments": 0,
}

if {row["dataset"] for row in metrics} != set(expected_rejected):
    raise ValueError("Unexpected quality metrics datasets.")

for row in metrics:
    name = row["dataset"]

    if row["batch_id"] != batch_id:
        raise ValueError(f"Invalid quality batch: {name}")

    if row["input_records"] != (
        row["valid_records"] + row["rejected_records"] + row["duplicate_records"]
    ):
        raise ValueError(f"Reconciliation failed: {name}")

    if row["input_records"] != expected_counts[f"bronze_{name}"]:
        raise ValueError(f"Invalid input count: {name}")

    if row["valid_records"] != expected_counts[f"silver_{name}"]:
        raise ValueError(f"Invalid valid count: {name}")

    if row["rejected_records"] != expected_rejected[name]:
        raise ValueError(f"Invalid rejected count: {name}")

    if row["duplicate_records"] != 0:
        raise ValueError(f"Unexpected duplicates: {name}")

    print(f"PASS: quality reconciliation for {name}")

# COMMAND ----------

kpis = spark.table(f"{namespace}.gold_business_kpis").first()

expected_kpis = {
    "total_orders": 1598,
    "active_customers": 476,
    "total_revenue": 17120904.23,
    "average_order_value": 10713.957590738426,
    "total_items_sold": 14039,
}

for name, expected in expected_kpis.items():
    actual = kpis[name]

    if actual is None or not isclose(
        float(actual),
        float(expected),
        rel_tol=0,
        abs_tol=0.01,
    ):
        raise ValueError(f"KPI {name}: expected {expected}, got {actual}")

    print(f"PASS: {name} = {actual}")

# COMMAND ----------

for table, column in (
    ("gold_product_revenue", "product_revenue"),
    ("gold_category_revenue", "category_revenue"),
    ("gold_customer_revenue", "customer_revenue"),
):
    total = spark.table(f"{namespace}.{table}").agg(F.sum(column).alias("total")).first()["total"]

    if total is None or not isclose(
        float(total),
        float(kpis["total_revenue"]),
        rel_tol=0,
        abs_tol=0.01,
    ):
        raise ValueError(f"Revenue reconciliation failed: {table}")

    print(f"PASS: revenue reconciliation for {table}")

print(f"MEDALLION QUALITY GATE PASS - batch {batch_id}")
