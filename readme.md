# E-Commerce Sales Data Pipeline

## Overview
End-to-end PySpark and SQL data pipeline implemented and executed in Databricks to ingest raw e-commerce files (`Customer.xlsx`, `Products.csv`, `Orders.json`) into Delta tables, resolve data quality issues, build enriched tables, generate multi-dimensional profit aggregates, and run SQL reporting queries.

## Files Included
- `e_commerce_data_flow_pipeline.ipynb` — Main Databricks notebook (exported with execution outputs) covering raw Delta table creation, enrichment, profit aggregation (PySpark), and SQL reporting queries.
- `transformations_module.py` — Reusable PySpark transformation functions with explicit schemas and input validation.
- `unit_tests.ipynb` — Unit tests validating data cleaning, deduplication, profit rounding, aggregations, and schema error handling.

## Execution & Setup Steps
1. **Source Data Staging:** Uploaded `Customer.xlsx`, `Products.csv`, and `Orders.json` to Unity Catalog Volume (`/Volumes/workspace/e_commerce/e_com_raw_data`).
2. **Raw Layer (`e_commerce.raw_*`):** Loaded the three source files with explicit `StructType` schemas and saved them as Delta tables (`raw_customers`, `raw_products`, `raw_orders`).
3. **Enriched Layer (`e_commerce.enriched_*`):** Cleaned and deduplicated customer and product dimensions (`enriched_customers`, `enriched_products`), joined them with deduplicated orders, rounded profit to 2 decimal places, and saved `enriched_orders` partitioned by `order_year`.
4. **Aggregate Layer (`e_commerce.profit_summary`):** Aggregated total profit, quantity, and order counts by `year`, `product_category`, `product_sub_category`, and `customer`.
5. **Validation & Reporting:** Executed all 5 unit tests in `unit_tests.py` and ran the 4 SQL reporting queries against `e_commerce.profit_summary` in Databricks.

## Observations & Assumptions from Source Data
1. **Customer Names (`Customer.xlsx`):** Several names had random digits and special characters mixed in (e.g., `Gary567 Hansen`, `[]-=;''Becky Pak`), and 8 rows had null names. Cleaned out non-name characters and replaced null names with `"Unknown"`.
2. **Duplicate Products (`Products.csv`):** 33 `Product ID` values appeared multiple times across different states with varying unit prices, though `Category` and `Sub-Category` were consistent. Deduplicated by `product_id` before joining to prevent duplicate order rows.
3. **Missing Product IDs in Orders (`Orders.json`):** 44 `Product ID`s used in `Orders.json` were absent from `Products.csv`. Used a `LEFT JOIN` defaulting missing categories to `"Unknown"` so no order profit is dropped. *(Alternative option: these IDs follow a 6-character prefix pattern such as `FUR-CH` for Furniture/Chairs, which can be used as a fallback lookup depending on business requirements.)*
4. **Duplicate Order Row (`Orders.json`):** Found 1 exact duplicate order line (`Order ID: US-2014-150119`, `Product ID: FUR-CH-10002965`) and removed it while preserving distinct multi-quantity lines on the same order.
5. **Profit & Dates:** Converted `d/M/yyyy` string dates using `to_date` and rounded `Profit` to 2 decimal places (`round(profit, 2)`).

## Performance Optimizations
- Used `F.broadcast()` when joining the smaller `enriched_customers` and `enriched_products` tables onto `orders` to avoid shuffle overhead.
- Partitioned `enriched_orders` by `order_year` and applied `OPTIMIZE ... ZORDER BY` on frequently filtered columns (`customer_id`, `category`, `year`).