# E-Commerce Sales Data Pipeline

## Overview
End-to-end PySpark and SQL data pipeline implemented and executed in Databricks to ingest raw e-commerce files (`Customer.xlsx`, `Products.csv`, `Orders.json`) into Delta tables, resolve data quality anomalies in the Silver layer while keeping Bronze immutable, build enriched tables, generate multi-dimensional profit aggregates, and validate the pipeline with an automated 83-item `pytest` data-quality suite.

## Files Included
- `e_commerce_data_flow_pipeline.ipynb` — Main Databricks notebook (exported with execution outputs) covering raw Delta table creation, enrichment, profit aggregation (PySpark), and SQL reporting queries.
- `transformations_module.py` — Reusable PySpark transformation functions with explicit schemas, Silver-layer cleansing, and defensive input validation.
- `test_pipeline_data_quality.py` — Automated `pytest` suite (83 checks across `TC-01` to `TC-28`) validating Bronze source-to-table parity, Silver dimensions and orders, Gold reconciliations, and schema/error contracts.
- `unit_tests.ipynb` — Databricks runner notebook executing `test_pipeline_data_quality.py` and exporting self-contained HTML test reports.
- `qa_test_results.html` — Initial baseline QA test report (80 passed, 3 failed) highlighting source and uncleaned Silver anomalies.
- `qa_test_results_after_fix.html` — Post-remediation QA test report (82 passed, 1 documented upstream Bronze finding) confirming all Silver and Gold checks pass.

## Execution & Setup Steps
1. **Source Data Staging:** Uploaded `Customer.xlsx`, `Products.csv`, and `Orders.json` to Unity Catalog Volume (`/Volumes/workspace/e_commerce/e_com_raw_data`).
2. **Raw Layer (`e_commerce.raw_*`):** Loaded the three source files with explicit `StructType` schemas and saved them as immutable Delta tables (`raw_customers`, `raw_products`, `raw_orders`).
3. **Enriched Layer (`e_commerce.enriched_*`):** Cleaned and deduplicated customer and product dimensions (`enriched_customers`, `enriched_products`), joined them with deduplicated orders, rounded profit to 2 decimal places, and saved `enriched_orders` partitioned by `order_year`.
4. **Aggregate Layer (`e_commerce.profit_summary`):** Aggregated total profit, quantity, and order counts by `year`, `product_category`, `product_sub_category`, and `customer`.
5. **Validation & Reporting:** Executed all 83 `pytest` data-quality checks via `unit_tests.ipynb` (generating `qa_test_results.html` and `qa_test_results_after_fix.html`) and ran the SQL reporting queries against `e_commerce.profit_summary` in Databricks.

## Observations, Data Quality Findings & Assumptions
1. **Customer Names (`Customer.xlsx`):** Several names had random digits and special characters mixed in (e.g., `Gary567 Hansen`, `[]-=;''Becky Pak`), and 8 rows had null names. Cleaned out non-name characters, collapsed split spaces, and replaced null names with `"Unknown"`.
2. **Customer Phone Numbers (`Customer.xlsx` — Caught by `TC-16`):** Automated QA testing uncovered **135 corrupt phone rows** containing Excel formula errors (`#ERROR!`, `#VALUE!`) or negative numbers, plus **727 rows** with extensions/symbols/country codes failing the 9–10 digit format. Remediated in `enrich_customers()` (Silver layer, keeping Bronze raw data untouched) by mapping corrupt/blank records to `"Unknown"`, stripping extensions and symbols, normalizing 11-digit `1...` US numbers to 10 digits, and defaulting non-standard strings to `"Unknown"`.
3. **Product Prices & Duplicates (`Products.csv` — Caught by `TC-07`):**
   - 33 `Product ID` values appeared multiple times across different states with varying unit prices, while `Category` and `Sub-Category` remained consistent. Deduplicated by `product_id` before joining to prevent duplicate order rows.
   - `TC-07` flagged **52 upstream null/`NaN` rows** in `raw_products.price_per_product`. Preserved as-is to keep Bronze immutable; zero downstream impact because `enriched_orders` uses `orders.price`.
4. **Missing Product IDs in Orders (`Orders.json`):** 44 `Product ID`s used in `Orders.json` were absent from `Products.csv`. Used a `LEFT JOIN` defaulting missing categories to `"Unknown"` so no order profit is dropped. *(Alternative option: these IDs follow a 6-character prefix pattern such as `FUR-CH` for Furniture/Chairs, which can be used as a fallback lookup depending on business requirements.)*
5. **Duplicate Order Row (`Orders.json`):** Found 1 exact duplicate order line (`Order ID: US-2014-150119`, `Product ID: FUR-CH-10002965`) and removed it while preserving distinct multi-quantity lines on the same order.
6. **Profit & Dates:** Converted `d/M/yyyy` string dates using `to_date` and rounded `Profit` to 2 decimal places (`round(profit, 2)`). Negative `total_profit` values in `profit_summary` are permitted as valid loss-making discounted orders and reconciled against `enriched_orders`.

## Performance Optimizations
- Used `F.broadcast()` when joining the smaller `enriched_customers` and `enriched_products` tables onto `orders` to avoid shuffle overhead.
- Partitioned `enriched_orders` by `order_year` and applied `OPTIMIZE ... ZORDER BY` on frequently filtered columns (`customer_id`, `category`, `year`).
- Cached Delta tables at `scope="session"` in `test_pipeline_data_quality.py` so all 83 checks execute in ~57 seconds without repeated disk reads.