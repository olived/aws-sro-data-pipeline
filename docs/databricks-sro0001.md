# SRO0001 — Silver to Gold in Databricks

[Project overview](../README.md) · [Screenshots and evidence](evidence/databricks/)

This proof of concept extends the existing AWS SRO pipeline with a Databricks transformation. It reads policy (`apolice`) data from the AWS Silver layer, investigates repeated records and creates a corrected Gold result in a managed Delta table.

## Architecture and scope

```mermaid
flowchart TD
    A["AWS S3: Silver Parquet"] --> B["Unity Catalog: read-only access"]
    B --> C["Databricks: PySpark validation"]
    C --> D["Managed Delta Gold"]
    A --> E["Existing AWS Glue Gold"]
    E --> F["Existing SRO0001 JSON"]
    D --> G["Compare counts and amounts"]
    F --> G
```

| Component | Location |
| --- | --- |
| Silver input | `s3://dgo-sro-data-lake/silver/apolice/` |
| Existing AWS Glue Gold | `s3://dgo-sro-data-lake/gold/apolice/` |
| Databricks external location | `sro_data_lake_ro` |
| Corrected Delta table | `workspace.sro_poc.apolice_gold_corrigida` |
| Executed notebook | `SRO0001 - Silver para Gold` |

The external location is configured for read-only use. The notebook writes its corrected output to a managed Databricks table; it does not modify the original AWS S3 files.

## What the existing data showed

The Silver input had **60 rows representing 10 distinct policy codes**. Each policy appeared six times. The notebook checked the distinct premium and coverage-limit values within each policy group before selecting one value per policy.

The inspected AWS Glue Gold path contained three historical aggregate rows:

| Gold row | Policy count | Premium (BRL) | Coverage limit (BRL) |
| --- | ---: | ---: | ---: |
| 1 | 10 | 177,500 | 12,750,000 |
| 2 | 30 | 532,500 | 38,250,000 |
| 3 | 60 | 1,065,000 | 76,500,000 |
| **Sum of the three rows** | **100** | **1,775,000** | **127,500,000** |

The existing Glue Gold processing aggregates Silver rows without first counting each policy only once. Its JSON job then sums the Gold rows. Therefore, **100 is a sum of historical aggregate counts, not 100 distinct policies**. This investigation did not determine why the Silver records were repeated upstream.

## Databricks transformation

The PySpark notebook:

1. Reads the Silver Parquet files and counts the input rows.
2. Groups by insurer, currency and policy code to inspect repetitions and distinct financial values.
3. Checks for missing policy codes and divergent premium or coverage-limit values within a policy group.
4. Selects one premium and one coverage-limit value per policy, then aggregates by insurer and currency.
5. Reads the existing AWS Glue Gold data for comparison.
6. Creates the `workspace.sro_poc` schema if needed and saves the corrected result as a managed Delta table using overwrite mode.

The validated result was:

| Insurer | Currency | Policies | Premium (BRL) | Coverage limit (BRL) |
| ---: | :---: | ---: | ---: | ---: |
| 5185 | BRL | **10** | **177,500** | **12,750,000** |

The full notebook was run again. For the same input snapshot, the Delta table still contained **one row with the same values**.

## Evidence and limitations

The [Databricks evidence folder](evidence/databricks/) contains screenshots of the duplicate diagnosis, validated totals, existing AWS Glue Gold rows, their combined totals and the corrected Delta result.

This validation covers the inspected SRO0001 policy data and the chosen policy key. It does not establish why duplicates arose, validate every Silver column or repair the existing AWS Glue and JSON jobs. The notebook currently exists in the Databricks workspace; its source has not yet been exported to this repository.
