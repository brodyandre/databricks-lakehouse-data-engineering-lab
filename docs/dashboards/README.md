# Retail Lakehouse AI/BI dashboard

The Databricks dashboard definition contains four SQL datasets, ten KPI
counters, a horizontal revenue bar chart, a data quality table and five
text widgets. It reads managed Gold and quality tables; it does not write data.

## Reproduce in Databricks

1. Deploy and run `medallion_job` using the repository instructions.
2. In the target Databricks workspace, import
   `retail-lakehouse-analytics.lvdash.json` as an AI/BI dashboard.
3. In a different catalog or schema, replace `workspace.las_dataengineer`
   in all four dataset queries with the target catalog and schema. Select
   an available SQL warehouse and run each dataset.
4. Verify the KPI values against the project README. Review the layout,
   publish if desired, and configure viewer permissions according to the
   workspace's access policy.

See [Databricks dashboard import/export documentation](https://docs.databricks.com/aws/en/dashboards/automate/import-export).

The definition is a structurally validated copy of the exported dashboard
with one unused duplicate dataset removed. The four active datasets and
all widget definitions were preserved. Re-import of this cleaned copy
has not been tested. The screenshots in `../images/` are cropped from
actual execution and dashboard editing views on December 13, 2026;
they are not mockups or a publicly hosted dashboard. All data are synthetic.
