# Databricks Lakehouse Data Engineering Lab

![CI](https://github.com/brodyandre/databricks-lakehouse-data-engineering-lab/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Enabled-00ADD8)

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Validated Results](#validated-results)
  - [Business KPIs](#business-kpis)
- [Databricks execution and AI/BI dashboard](#databricks-execution-and-aibi-dashboard)
  - [Serverless Medallion workflow](#serverless-medallion-workflow)
  - [Business intelligence](#business-intelligence)
  - [Data quality and governance](#data-quality-and-governance)
- [Engineering Capabilities](#engineering-capabilities)
- [Repository Structure](#repository-structure)
- [Local Development](#local-development)
- [Databricks Deployment](#databricks-deployment)
- [Operational Validation](#operational-validation)
- [Scope and Limitations](#scope-and-limitations)
- [Databricks Academy credentials](#databricks-academy-credentials)
- [Author](#author)

## Overview

An end-to-end data engineering portfolio project implementing a
batch-oriented Lakehouse for a synthetic retail and e-commerce
business scenario.

The solution was developed and validated locally and on Databricks
Free Edition using serverless compute, Unity Catalog, PySpark,
Delta Lake, automated data quality controls, and declarative
workflow deployment.

[↑ Back to Table of Contents](#table-of-contents)

## Architecture

```mermaid
flowchart TD
    A[Synthetic Retail Data] --> B[Bronze - Delta Tables]
    B --> C[Silver - Data Quality]
    C --> D[Gold - Analytical Tables]
    C --> E[Rejected Records]
    C --> F[Quality Metrics]
    D --> G[Quality Gate]
    F --> G
    E --> G
    G --> H[SQL and Business Analytics]
```

The Databricks workflow executes four sequential tasks:

1. Bronze ingestion
2. Silver transformation
3. Gold analytical processing
4. Automated quality validation

[↑ Back to Table of Contents](#table-of-contents)

## Technology Stack

| Technology | Application |
|---|---|
| Databricks | Lakehouse platform and serverless execution |
| Apache Spark / PySpark | Distributed data processing |
| Delta Lake | Transactional table storage |
| Unity Catalog | Catalog, schema and managed tables |
| Databricks Jobs | Pipeline orchestration |
| Declarative Automation Bundles | Infrastructure and job deployment |
| Python 3.12 | Data engineering and development |
| Spark SQL | Analytical queries and data validation |
| pytest | Automated regression testing |
| Ruff | Code quality and formatting |
| GitHub Actions | Continuous integration |

[↑ Back to Table of Contents](#table-of-contents)

## Validated Results

The deterministic synthetic dataset contains six retail entities.

| Dataset | Bronze | Silver | Rejected |
|---|---:|---:|---:|
| Customers | 500 | 495 | 5 |
| Products | 100 | 100 | 0 |
| Orders | 2,000 | 2,000 | 0 |
| Order items | 5,930 | 5,871 | 59 |
| Payments | 2,000 | 2,000 | 0 |
| Shipments | 1,814 | 1,814 | 0 |
| **Total** | **12,344** | **12,280** | **64** |

Overall data acceptance rate: **99.48%**.

[↑ Back to Table of Contents](#table-of-contents)

### Business KPIs

All financial results represent synthetic educational data.

| Indicator | Validated result |
|---|---:|
| Commercial revenue | BRL 17,120,904.23 |
| Eligible orders | 1,598 |
| Active customers | 476 |
| Average order value | BRL 10,713.96 |
| Items sold | 14,039 |

Commercial revenue is calculated from valid order items associated
with eligible orders and valid customers. It does not represent
cash settlement or real-world financial results.

[↑ Back to Table of Contents](#table-of-contents)

## Databricks execution and AI/BI dashboard

The following evidence was captured on December 13, 2026, in Databricks
Free Edition. Screenshots are cropped to the relevant content to avoid
exposing unrelated workspace information.

[↑ Back to Table of Contents](#table-of-contents)

### Serverless Medallion workflow

All four sequential tasks completed successfully in two end-to-end runs.
The workflow includes an automated quality gate for record counts, batch
consistency and business KPI reconciliation.

![Successful Bronze, Silver, Gold and validation tasks in Databricks](docs/images/databricks-medallion-workflow.png)

[↑ Back to Table of Contents](#table-of-contents)

### Business intelligence

The AI/BI dashboard reads Gold Delta tables and displays commercial KPIs
and revenue by category. All monetary values represent synthetic data.

![Business KPI counters in the Databricks dashboard editor](docs/images/databricks-business-kpis.png)

[↑ Back to Table of Contents](#table-of-contents)

### Data quality and governance

The dashboard also displays the reconciliation of input, accepted,
rejected and duplicate records, including quality rates by entity.

![Data quality metrics and entity-level reconciliation](docs/images/databricks-data-quality.png)

The [dashboard definition](docs/dashboards/retail-lakehouse-analytics.lvdash.json)
contains four SQL datasets, ten KPI counters, a bar chart and a detailed
quality table. See the [import and configuration guide](docs/dashboards/README.md)
to reproduce the dashboard in an authorized workspace. The optimized
export was structurally validated; its re-import is not yet verified.

The workspace is not intended for unrestricted public access. The
screenshots and definition provide reproducible portfolio evidence
without requiring access to the author's workspace.

[↑ Back to Table of Contents](#table-of-contents)

## Engineering Capabilities

- Reproducible synthetic data generation
- Medallion Architecture with Bronze, Silver and Gold layers
- Managed Delta tables
- Business-key deduplication
- Data quality rules and rejected-record isolation
- Quality metrics and record-count reconciliation
- Batch-level lineage using ingestion identifiers
- Commercial aggregations and analytical datasets
- Automated quality gates
- Sequential workflow orchestration
- Repeatable snapshot processing
- Python wheel packaging
- Declarative Databricks deployment
- Automated testing and continuous integration

[↑ Back to Table of Contents](#table-of-contents)

## Repository Structure

```text
.
├── .github/workflows/       # Continuous integration
├── data/generator/          # Local execution and data generation
├── docs/                    # Technical documentation
├── notebooks/databricks/    # Databricks execution notebooks
├── resources/databricks/    # Declarative job definitions
├── sql/                     # SQL environment setup
├── src/databricks_lakehouse/
│   ├── bronze/              # Bronze ingestion
│   ├── silver/              # Quality and transformations
│   ├── gold/                # Business analytics
│   ├── config/              # Runtime configuration
│   ├── schemas/             # Data contracts
│   └── synthetic/           # Packaged data generator
├── tests/                   # Automated tests
├── databricks.yml           # Bundle configuration
└── pyproject.toml           # Python project configuration
```

[↑ Back to Table of Contents](#table-of-contents)

## Local Development

Prerequisites:

- Python 3.12
- Java 17 LTS (the version used by CI)
- Git

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip install -e .
```

Generate the local datasets and execute the processing layers:

```bash
python data/generator/generate_retail_data.py
python data/generator/run_bronze_ingestion.py
python data/generator/run_silver_processing.py
python data/generator/run_gold_processing.py
```

Run the quality checks:

```bash
ruff check .
ruff format --check .
python -m pytest
```

Latest local regression checkpoint: **62 passing tests**.

[↑ Back to Table of Contents](#table-of-contents)

## Databricks Deployment

The project includes a Declarative Automation Bundle and a
serverless Medallion workflow.

Before deploying to another workspace, configure the workspace
host in `databricks.yml`, authenticate the Databricks CLI,
and ensure that the target catalog and schema are accessible.

Use a development target and a dedicated schema for the lab.

```bash
databricks bundle validate --target dev --profile databricks-free
databricks bundle deploy --target dev --profile databricks-free
databricks bundle run medallion_job --target dev --profile databricks-free
```

The bundle builds and uploads the Python wheel required by
the workflow.

[↑ Back to Table of Contents](#table-of-contents)

## Operational Validation

On December 13, 2026, the complete Medallion workflow was
successfully executed on Databricks Free Edition.

Validation includes:

- Expected row counts across all three layers
- Rejected-record counts
- Duplicate-count reconciliation
- Consistent batch identifiers
- Business KPI validation
- Revenue reconciliation across analytical tables
- Repeated end-to-end workflow execution

[↑ Back to Table of Contents](#table-of-contents)

## Scope and Limitations

This project is a production-oriented educational lab, not a
production service.

The current implementation processes deterministic batch
snapshots using overwrite semantics. Incremental MERGE operations,
Structured Streaming, production-scale performance benchmarks,
and cross-table atomic publication are outside the current scope.

[↑ Back to Table of Contents](#table-of-contents)

## Databricks Academy credentials

Luiz André de Souza completed the **Data Engineer Learning Plan** on December 18, 2026 (11 courses, 16h 22m). The eight Knowledge Badges below cover ingestion, orchestration, pipelines, DevOps, privacy, performance and deployment.

<p align="center">
  <img src="docs/badges/lakeflow-connect.webp" width="21%" alt="Data Ingestion with Lakeflow Connect">
  <img src="docs/badges/lakeflow-jobs.webp" width="21%" alt="Deploy Workloads with Lakeflow Jobs">
  <img src="docs/badges/spark-pipelines.webp" width="21%" alt="Build Data Pipelines with Apache Spark Declarative Pipelines">
  <img src="docs/badges/advanced-pipelines.webp" width="21%" alt="Advanced Techniques with Apache Spark Declarative Pipelines">
</p>

<p align="center">
  <img src="docs/badges/devops.webp" width="21%" alt="DevOps Essentials for Data Engineering">
  <img src="docs/badges/privacy.webp" width="21%" alt="Databricks Data Privacy">
  <img src="docs/badges/performance.webp" width="21%" alt="Databricks Performance Optimization">
  <img src="docs/badges/bundles.webp" width="21%" alt="Automated Deployment with Declarative Automation Bundles">
</p>

See the [validated results](#validated-results) for the Bronze-to-Silver record counts and the [Databricks deployment](#databricks-deployment) for the bundle workflow.

[↑ Back to Table of Contents](#table-of-contents)

## Author

**Luiz André de Souza**

Data Engineering | Python | SQL | Databricks | Cloud | DataOps

[LinkedIn](https://www.linkedin.com/in/luiz-andre-souza-data-engineer/)

[↑ Back to Table of Contents](#table-of-contents)
