# Olist Lakehouse: Medallion Pipeline on Databricks (PySpark + Delta Lake)

An end-to-end batch pipeline on the Brazilian Olist e-commerce dataset (~100K orders), built with
PySpark and Delta Lake on Databricks. Raw CSVs flow through bronze, silver and gold layers, with
automated data-quality checks and unit-tested transformations.

## Architecture

```
Olist CSVs (Unity Catalog volume)
        |
   01_bronze_ingest   raw -> Delta, all strings + audit columns (_source_file, _ingested_at)
        |
   02_silver_clean    typed, de-duplicated, MERGE upsert, quality checks (fail on critical)
        |
   03_gold_marts      fact_orders, monthly_revenue, delivery_review_impact, customer_rfm
```

| Layer | Tables | Purpose |
|---|---|---|
| Bronze | orders, customers, order_items, order_payments, order_reviews, products, sellers, category_translation | Faithful copy of the source, replayable |
| Silver | orders, customers, order_items, order_reviews, quality_results | Clean, typed, de-duplicated, validated |
| Gold | fact_orders, monthly_revenue, delivery_review_impact, customer_rfm | Analytics-ready marts |

## What it demonstrates

- **Delta Lake:** managed Delta tables, idempotent `MERGE` upsert, `OPTIMIZE ... ZORDER`, `DESCRIBE HISTORY`.
- **PySpark:** window functions (`row_number`, `ntile`), joins, aggregations, schema-on-read casting.
- **Testable transformations:** all logic lives in `src/lakehouse/transforms.py` as pure
  DataFrame-in, DataFrame-out functions, so it is unit-tested locally with pytest and reused unchanged in notebooks.
- **Data quality:** `src/lakehouse/quality.py` runs not-null, uniqueness, range and referential checks,
  stores results in a Delta table and fails the job on critical violations.
- **CI:** GitHub Actions runs the test suite on every push.
- **Data-modelling detail:** Olist's `customer_id` is per order, so customer metrics use `customer_unique_id`.

## Run it

1. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and create a free
   [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace.
2. Add this repo as a Git folder (Workspace > Create > Git folder).
3. Run `notebooks/00_config` once, then upload the CSVs to the volume `workspace.olist_raw.files`.
4. Run `01_bronze_ingest`, `02_silver_clean`, `03_gold_marts` in order (or chain them in a Databricks Job).

Run the tests locally (Java 17+ required for Spark):

```bash
pip install -r requirements-dev.txt
pytest -q
```

## Results

Run on Databricks Free Edition (serverless compute) against the full Olist dataset.

| Metric | Value |
|---|---|
| Orders in `gold.fact_orders` | 99,441 |
| Customers scored in `gold.customer_rfm` (unique customers with a delivered order) | 93,358 |
| One-time buyers | about 97% |
| Avg review score, delivered on time or early (89,018 orders) | 4.29 |
| Avg review score, 1-3 days late (1,841 orders) | 3.30 |
| Avg review score, 4-7 days late (1,740 orders) | 2.10 |
| Avg review score, 8+ days late (2,765 orders) | 1.69 |

RFM segments (revenue in BRL):

| Segment | Customers | Revenue |
|---|---|---|
| Lost | 36,349 | 5,072,412 |
| New customers | 36,141 | 5,069,323 |
| Needs attention | 18,067 | 2,351,354 |
| Loyal / At risk | 1,600 | 403,251 |
| Champions | 1,201 | 325,158 |

**Takeaways:** review scores fall from 4.29 to 1.69 as delivery slips past 8 days, and almost
all customers never return, so retention and delivery reliability are the biggest levers.

## Design decisions

- **Bronze stores strings only**, so one malformed value can never fail ingestion; typing and rejection happen in silver.
- **Orders are merged, not overwritten**, so re-running with new data is idempotent.
- **Frequency in RFM is banded (1 / 2 / 3+)** because almost all customers buy once and quintiles would be meaningless.
- **Non-critical checks log, critical checks fail the run.**

## Limitations

- Batch only; no streaming or Auto Loader incremental ingestion yet.
- Data is a static 2016 to 2018 snapshot, so recency is measured relative to the last order in the data.
- Built and tested on Databricks Free Edition (serverless compute), not a production workspace.

## Structure

```
notebooks/  00_config, 01_bronze_ingest, 02_silver_clean, 03_gold_marts
src/lakehouse/  transforms.py, quality.py
tests/  unit tests (pytest, local Spark)
.github/workflows/ci.yml
```
