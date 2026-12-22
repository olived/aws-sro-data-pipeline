# Databricks SRO0001 — Evidence

Screenshots captured on December 22, 2026, during the Databricks extension of the AWS SRO pipeline.

| Image | Evidence |
| --- | --- |
| [01 — Silver duplicate diagnosis](01-silver-dedup-diagnostic.webp) | Ten distinct policies, each repeated six times; premium and coverage limit are consistent within each policy. |
| [02 — Validated Silver totals](02-silver-validated-totals.webp) | After counting each policy once: BRL 177,500 in premium and BRL 12,750,000 in coverage limit. |
| [03 — Existing AWS Glue Gold](03-aws-glue-gold-history.webp) | Three historical Gold rows with policy counts of 10, 30, and 60. |
| [04 — Sum of Glue Gold rows](04-aws-json-aggregate.webp) | Summing those three rows produces a count of 100 and inflated financial totals. |
| [05 — Corrected Databricks Delta Gold](05-databricks-delta-result.webp) | After rerunning the notebook, the managed Delta table contains one row: 10 policies, BRL 177,500 in premium, and BRL 12,750,000 in coverage limit. |

The notebook reads the AWS Silver Parquet files through a read-only external location and writes the corrected result to `workspace.sro_poc.apolice_gold_corrigida` in Databricks. The original AWS S3 files were not modified.
