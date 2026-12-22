# Databricks SRO0001 — Evidence

Screenshots from the Databricks extension of the AWS SRO pipeline, validated on December 22, 2026.

The images document:

- A successful read-only connection from Databricks Unity Catalog to the POC S3 bucket.
- The PySpark Silver read: 60 rows representing 10 distinct policies, each repeated six times.
- The existing AWS Glue Gold outputs: aggregates of 10, 30, and 60 policies, whose sum produced 100 in the SRO0001 JSON.
- The corrected managed Delta Gold: 10 policies, BRL 177,500 in premium, and BRL 12,750,000 in coverage limit.
- A complete notebook rerun that retained one row and the same totals in the Delta table.

The original AWS S3 files were not modified.
