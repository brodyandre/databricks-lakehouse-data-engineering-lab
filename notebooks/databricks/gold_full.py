# Databricks notebook source
# ruff: noqa: F821

from pyspark.sql.functions import lit

from databricks_lakehouse.gold.analytics import (
    build_business_kpis,
    build_category_revenue,
    build_customer_revenue,
    build_order_revenue,
    build_product_revenue,
)
from databricks_lakehouse.managed import (
    require_single_batch,
    write_managed_delta,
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

datasets = {
    name: spark.table(f"{namespace}.silver_{name}")
    for name in ("customers", "products", "orders", "order_items")
}

batch_id = require_single_batch(datasets)

customers = datasets["customers"]
products = datasets["products"]
orders = datasets["orders"]
order_items = datasets["order_items"]

# COMMAND ----------

order_revenue = build_order_revenue(
    orders=orders,
    order_items=order_items,
    customers=customers,
)

product_revenue = build_product_revenue(
    orders=orders,
    order_items=order_items,
    products=products,
    customers=customers,
)

category_revenue = build_category_revenue(product_revenue)

customer_revenue = build_customer_revenue(
    customers=customers,
    order_revenue=order_revenue,
)

business_kpis = build_business_kpis(order_revenue)

outputs = {
    "order_revenue": order_revenue,
    "product_revenue": product_revenue,
    "category_revenue": category_revenue,
    "customer_revenue": customer_revenue,
    "business_kpis": business_kpis,
}

# COMMAND ----------

for name, dataframe in outputs.items():
    target = f"{namespace}.gold_{name}"

    write_managed_delta(
        dataframe.withColumn("_batch_id", lit(batch_id)),
        target,
    )

    print(f"Created {target}")

print(f"Gold processing completed for batch {batch_id}")
