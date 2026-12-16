# ==============================================================================
# E-COMMERCE DATA PIPELINE — PYTEST DATA QUALITY SUITE
# ==============================================================================
# Organized into 5 groups:
#   1. Bronze Layer — Raw tables, direct file row/col counts, schema columns,
#      non-null/non-blank keys, and raw numeric hygiene.
#   2. Silver Layer (Dimensions) — enriched_customers and enriched_products
#      uniqueness, retention, nulls, names, email, and phone hygiene.
#   3. Silver Layer (Orders) — Deduplication, zero join fan-out, nulls,
#      numeric validity, date chronology, year attribution, bounds, orphan FKs.
#   4. Gold Layer (Summary) — e_commerce.profit_summary completeness,
#      null/NaN/Inf checks, grain uniqueness, non-negative quantities/amounts,
#      and Silver-to-Gold reconciliations.
#   5. Schema & Error Contracts — clean_column_names and expected
#      ValueError / FileNotFoundError checks.
# ==============================================================================

import openpyxl
import pytest
from pyspark.sql import SparkSession, functions as F
from transformations_module import (
    CUSTOMER_SCHEMA,
    clean_column_names,
    enrich_customers,
    enrich_orders,
    enrich_products,
    read_excel_file,
)

RAW_DIR = "/Volumes/workspace/e_commerce/e_com_raw_data"


def _read_source_file_df(spark, table_fixture):
    if table_fixture == "raw_customers":
        wb = openpyxl.load_workbook(f"{RAW_DIR}/Customer.xlsx", read_only=True)
        first_sheet = wb.sheetnames[0]
        wb.close()
        return clean_column_names(
            read_excel_file(spark, f"{RAW_DIR}/Customer.xlsx", first_sheet, CUSTOMER_SCHEMA)
        )
    if table_fixture == "raw_products":
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{RAW_DIR}/Products.csv")
        return clean_column_names(df)
    if table_fixture == "raw_orders":
        df = spark.read.option("multiLine", "true").json(f"{RAW_DIR}/Orders.json")
        return clean_column_names(df)
    raise ValueError(f"Unknown table_fixture: {table_fixture}")


@pytest.fixture(scope="session")
def spark():
    """Reuse active Databricks SparkSession or initialize a local session."""
    active = SparkSession.getActiveSession()
    return active if active is not None else SparkSession.builder.appName("e_commerce_qa_suite").getOrCreate()


@pytest.fixture(scope="session")
def raw_customers(spark):
    return spark.table("e_commerce.raw_customers").cache()


@pytest.fixture(scope="session")
def raw_products(spark):
    return spark.table("e_commerce.raw_products").cache()


@pytest.fixture(scope="session")
def raw_orders(spark):
    return spark.table("e_commerce.raw_orders").cache()


@pytest.fixture(scope="session")
def enriched_customers(spark):
    return spark.table("e_commerce.enriched_customers").cache()


@pytest.fixture(scope="session")
def enriched_products(spark):
    return spark.table("e_commerce.enriched_products").cache()


@pytest.fixture(scope="session")
def enriched_orders(spark):
    return spark.table("e_commerce.enriched_orders").cache()


@pytest.fixture(scope="session")
def profit_summary(spark):
    return spark.table("e_commerce.profit_summary").cache()


# ==============================================================================
# 1. BRONZE LAYER — RAW TABLE, SOURCE PARITY & SCHEMA CONTRACTS
# ==============================================================================

@pytest.mark.parametrize(
    "table_fixture",
    [
        pytest.param("raw_customers", id="raw_customers_is_populated"),
        pytest.param("raw_products", id="raw_products_is_populated"),
        pytest.param("raw_orders", id="raw_orders_is_populated"),
    ],
)
def test_raw_tables_are_populated(request, table_fixture):
    print(f"TC-01 :: Verify {table_fixture} has more than 0 rows")
    df = request.getfixturevalue(table_fixture)
    cnt = df.count()
    assert cnt > 0, f"[Empty Raw Table] {table_fixture} has 0 rows"


@pytest.mark.parametrize(
    "table_fixture",
    [
        pytest.param("raw_customers", id="raw_customers_no_blank_rows"),
        pytest.param("raw_products", id="raw_products_no_blank_rows"),
        pytest.param("raw_orders", id="raw_orders_no_blank_rows"),
    ],
)
def test_raw_tables_have_no_blank_rows(request, table_fixture):
    print(f"TC-02 :: Verify {table_fixture} has no completely blank rows")
    df = request.getfixturevalue(table_fixture)
    total = df.count()
    non_blank = df.dropna(how="all").count()
    assert total == non_blank, f"[Blank Rows] {table_fixture} contains {total - non_blank} completely null rows"


@pytest.mark.parametrize(
    "table_fixture",
    [
        pytest.param("raw_customers", id="raw_customers_row_count_matches_file"),
        pytest.param("raw_products", id="raw_products_row_count_matches_file"),
        pytest.param("raw_orders", id="raw_orders_row_count_matches_file"),
    ],
)
def test_raw_table_row_count_matches_source_file(request, spark, table_fixture):
    print(f"TC-03 :: Verify {table_fixture} row count matches source file")
    raw_df = request.getfixturevalue(table_fixture)
    file_df = _read_source_file_df(spark, table_fixture)
    assert raw_df.count() == file_df.count(), (
        f"[Row Count Mismatch] {table_fixture} has {raw_df.count()} rows, source file has {file_df.count()}"
    )


@pytest.mark.parametrize(
    "table_fixture",
    [
        pytest.param("raw_customers", id="raw_customers_col_count_matches_file"),
        pytest.param("raw_products", id="raw_products_col_count_matches_file"),
        pytest.param("raw_orders", id="raw_orders_col_count_matches_file"),
    ],
)
def test_raw_table_column_count_matches_source_file(request, spark, table_fixture):
    print(f"TC-04 :: Verify {table_fixture} column count matches source file")
    raw_df = request.getfixturevalue(table_fixture)
    file_df = _read_source_file_df(spark, table_fixture)
    assert len(raw_df.columns) == len(file_df.columns), (
        f"[Column Count Mismatch] {table_fixture} has {len(raw_df.columns)} cols, source file has {len(file_df.columns)}"
    )


@pytest.mark.parametrize(
    "table_fixture, expected_columns",
    [
        pytest.param(
            "raw_customers",
            ["customer_id", "customer_name", "email", "phone", "address", "segment", "country", "city", "state", "postal_code", "region"],
            id="raw_customers_schema_columns",
        ),
        pytest.param(
            "raw_products",
            ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"],
            id="raw_products_schema_columns",
        ),
        pytest.param(
            "raw_orders",
            ["row_id", "order_id", "order_date", "ship_date", "ship_mode", "customer_id", "product_id", "quantity", "price", "discount", "profit"],
            id="raw_orders_schema_columns",
        ),
    ],
)
def test_raw_tables_match_expected_schema_columns(request, table_fixture, expected_columns):
    print(f"TC-05 :: Verify {table_fixture} schema columns match expected contract")
    df = request.getfixturevalue(table_fixture)
    assert df.columns == expected_columns, f"[Raw Schema Drift] {table_fixture}: expected {expected_columns}, got {df.columns}"


@pytest.mark.parametrize(
    "table_fixture, key_col",
    [
        pytest.param("raw_customers", "customer_id", id="raw_customers_pk_not_null"),
        pytest.param("raw_products", "product_id", id="raw_products_pk_not_null"),
        pytest.param("raw_orders", "order_id", id="raw_orders_pk_not_null"),
    ],
)
def test_raw_primary_keys_not_null_or_blank(request, table_fixture, key_col):
    print(f"TC-06 :: Verify {table_fixture}.{key_col} has no null or blank values")
    df = request.getfixturevalue(table_fixture)
    bad_cnt = df.filter(F.col(key_col).isNull() | (F.trim(F.col(key_col).cast("string")) == "")).count()
    assert bad_cnt == 0, f"[Raw Null/Blank Key] {table_fixture}.{key_col} has {bad_cnt} invalid records"


@pytest.mark.parametrize(
    "table_fixture, col_name",
    [
        pytest.param("raw_products", "price_per_product", id="raw_products_price_per_product_valid_numeric"),
        pytest.param("raw_orders", "quantity", id="raw_orders_quantity_valid_numeric"),
        pytest.param("raw_orders", "price", id="raw_orders_price_valid_numeric"),
        pytest.param("raw_orders", "discount", id="raw_orders_discount_valid_numeric"),
        pytest.param("raw_orders", "profit", id="raw_orders_profit_valid_numeric"),
    ],
)
def test_raw_numeric_and_price_columns_not_null_or_corrupt(request, table_fixture, col_name):
    print(f"TC-07 :: Verify {table_fixture}.{col_name} has no null, NaN, Inf, or '#' error values")
    df = request.getfixturevalue(table_fixture)
    bad_cnt = df.filter(
        F.col(col_name).isNull()
        | F.isnan(F.col(col_name).cast("double"))
        | F.col(col_name).cast("double").isin(float("inf"), float("-inf"))
        | F.col(col_name).cast("string").contains("#")
    ).count()
    assert bad_cnt == 0, f"[Corrupt/Null Numeric] {table_fixture}.{col_name} has {bad_cnt} null, NaN, or error rows"


def test_raw_products_price_per_product_non_negative(raw_products):
    print("TC-08 :: Verify raw_products.price_per_product is non-negative")
    neg_cnt = raw_products.filter(F.col("price_per_product").cast("double") < 0).count()
    assert neg_cnt == 0, f"[Negative Product Price] raw_products.price_per_product has {neg_cnt} negative rows"


# ==============================================================================
# 2. SILVER LAYER — ENRICHED CUSTOMERS & PRODUCTS CONTRACTS
# ==============================================================================

def test_enriched_customers_primary_key_is_unique(enriched_customers):
    print("TC-09 :: Verify enriched_customers.customer_id is unique")
    total = enriched_customers.count()
    distinct = enriched_customers.select("customer_id").distinct().count()
    assert total == distinct, f"[Duplicate Customers] Found {total - distinct} duplicate customer_ids"


def test_enriched_customers_retains_all_raw_customers(raw_customers, enriched_customers):
    print("TC-10 :: Verify enriched_customers retains all distinct non-null raw customers")
    expected_unique = raw_customers.filter(F.col("customer_id").isNotNull()).select(F.trim("customer_id")).distinct().count()
    actual = enriched_customers.count()
    assert actual == expected_unique, f"[Customer Retention] Expected {expected_unique} unique customers, got {actual}"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("customer_id", id="enriched_customers_customer_id_not_null"),
        pytest.param("customer_name", id="enriched_customers_customer_name_not_null"),
        pytest.param("country", id="enriched_customers_country_not_null"),
    ],
)
def test_enriched_customers_no_nulls(enriched_customers, col_name):
    print(f"TC-11 :: Verify enriched_customers.{col_name} has no null values")
    null_cnt = enriched_customers.filter(F.col(col_name).isNull()).count()
    assert null_cnt == 0, f"[Null Value] enriched_customers.{col_name} has {null_cnt} null rows"


def test_enriched_customers_names_free_of_digits_and_symbols(enriched_customers):
    print("TC-12 :: Verify enriched_customers.customer_name has no digits or invalid symbols")
    dirty_cnt = enriched_customers.filter(F.col("customer_name").rlike(r"[^a-zA-ZÀ-ÿ\s'\-]")).count()
    assert dirty_cnt == 0, f"[Dirty Names] Found {dirty_cnt} customer_name rows containing digits or invalid symbols"


def test_enriched_customers_names_properly_trimmed_and_spaced(enriched_customers):
    print("TC-13 :: Verify enriched_customers.customer_name is trimmed with single spaces")
    bad_cnt = enriched_customers.filter(
        (F.col("customer_name") != F.trim(F.col("customer_name")))
        | (F.length(F.trim(F.col("customer_name"))) == 0)
        | F.col("customer_name").rlike(r"\s{2,}")
    ).count()
    assert bad_cnt == 0, f"[Whitespace Anomaly] Found {bad_cnt} malformed customer_name strings"


def test_enriched_customers_null_raw_names_mapped_to_unknown(raw_customers, enriched_customers):
    print("TC-14 :: Verify null/blank raw customer names map to 'Unknown'")
    raw_null_ids = (
        raw_customers.filter(F.col("customer_name").isNull() | (F.trim(F.col("customer_name")) == ""))
        .select(F.trim("customer_id").alias("customer_id"))
        .distinct()
    )
    unmapped = raw_null_ids.join(enriched_customers, on="customer_id", how="inner").filter(F.col("customer_name") != "Unknown").count()
    assert unmapped == 0, f"[Fallback Error] {unmapped} null-name customers were not defaulted to 'Unknown'"


def test_enriched_customers_email_format_valid(enriched_customers):
    print("TC-15 :: Verify enriched_customers.email format is valid when present")
    bad_emails = enriched_customers.filter(
        F.col("email").isNotNull() & (~F.col("email").rlike(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"))
    ).count()
    assert bad_emails == 0, f"[Invalid Email] Found {bad_emails} malformed email addresses in enriched_customers"


@pytest.mark.parametrize(
    "mode",
    [
        pytest.param("no_corrupt_or_negative", id="enriched_customers_phone_no_corrupt_or_negative"),
        pytest.param("standardized_digits", id="enriched_customers_phone_standardized_digits"),
    ],
)
def test_enriched_customers_phone_hygiene(enriched_customers, mode):
    print(f"TC-16 :: Verify enriched_customers.phone hygiene ({mode})")
    if mode == "no_corrupt_or_negative":
        corrupt_phones = enriched_customers.filter(
            F.col("phone").isNotNull()
            & (F.col("phone").cast("string").contains("#") | F.col("phone").cast("string").startswith("-"))
        ).count()
        assert corrupt_phones == 0, f"[Corrupt Phone Anomaly] Found {corrupt_phones} phone records with '#' error or negative values"
    else:
        bad_phones = enriched_customers.filter(
            F.col("phone").isNotNull()
            & (F.col("phone").cast("string") != "Unknown")
            & (~F.col("phone").cast("string").rlike(r"^\d{9,10}$"))
        ).count()
        assert bad_phones == 0, f"[Unstandardized Phone] Found {bad_phones} phone records failing 9-10 digit format"


def test_enriched_products_primary_key_is_unique(raw_products, enriched_products):
    print("TC-17a :: Verify enriched_products.product_id is unique and matches raw distinct count")
    expected_unique = raw_products.filter(F.col("product_id").isNotNull()).select(F.trim("product_id")).distinct().count()
    total = enriched_products.count()
    distinct = enriched_products.select("product_id").distinct().count()
    assert total == distinct, f"[Duplicate Products] Found {total - distinct} duplicate product_ids"
    assert total == expected_unique, f"[Product Dedup Error] Expected {expected_unique} unique products, got {total}"


def test_enriched_products_state_column_dropped(enriched_products):
    print("TC-17b :: Verify 'state' column is dropped from enriched_products")
    assert "state" not in enriched_products.columns, "[Schema Error] 'state' column still exists in enriched_products"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("product_id", id="enriched_products_product_id_not_null"),
        pytest.param("category", id="enriched_products_category_not_null"),
        pytest.param("sub_category", id="enriched_products_sub_category_not_null"),
        pytest.param("product_name", id="enriched_products_product_name_not_null"),
    ],
)
def test_enriched_products_no_nulls(enriched_products, col_name):
    print(f"TC-17c :: Verify enriched_products.{col_name} has no null values")
    null_cnt = enriched_products.filter(F.col(col_name).isNull()).count()
    assert null_cnt == 0, f"[Null Value] enriched_products.{col_name} has {null_cnt} null rows"


# ==============================================================================
# 3. SILVER LAYER — ENRICHED ORDERS & REFERENTIAL INTEGRITY
# ==============================================================================

def test_enriched_orders_dedup_and_no_join_fanout(raw_orders, enriched_orders):
    print("TC-18 :: Verify enriched_orders deduplication and zero join row fan-out")
    dedup_cols = [
        "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "product_id", "quantity", "price", "discount", "profit",
    ]
    expected_cnt = (
        raw_orders.filter(F.col("order_id").isNotNull())
        .withColumn("order_id", F.trim("order_id"))
        .withColumn("customer_id", F.trim("customer_id"))
        .withColumn("product_id", F.trim("product_id"))
        .withColumn("profit", F.round(F.coalesce(F.col("profit").cast("double"), F.lit(0.0)), 2))
        .dropDuplicates(dedup_cols)
        .count()
    )
    actual_cnt = enriched_orders.count()
    assert actual_cnt == expected_cnt, f"[Row Count / Fan-Out Error] Expected {expected_cnt} deduplicated orders, got {actual_cnt}"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("order_id", id="enriched_orders_order_id_not_null"),
        pytest.param("order_date", id="enriched_orders_order_date_not_null"),
        pytest.param("ship_date", id="enriched_orders_ship_date_not_null"),
        pytest.param("order_year", id="enriched_orders_order_year_not_null"),
        pytest.param("customer_id", id="enriched_orders_customer_id_not_null"),
        pytest.param("customer_name", id="enriched_orders_customer_name_not_null"),
        pytest.param("country", id="enriched_orders_country_not_null"),
        pytest.param("product_id", id="enriched_orders_product_id_not_null"),
        pytest.param("category", id="enriched_orders_category_not_null"),
        pytest.param("sub_category", id="enriched_orders_sub_category_not_null"),
    ],
)
def test_enriched_orders_dimension_and_date_columns_no_nulls(enriched_orders, col_name):
    print(f"TC-19a :: Verify enriched_orders.{col_name} has no null values")
    null_cnt = enriched_orders.filter(F.col(col_name).isNull()).count()
    assert null_cnt == 0, f"[Null Value] enriched_orders.{col_name} has {null_cnt} null rows"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("quantity", id="enriched_orders_quantity_valid_numeric"),
        pytest.param("price", id="enriched_orders_price_valid_numeric"),
        pytest.param("discount", id="enriched_orders_discount_valid_numeric"),
        pytest.param("profit", id="enriched_orders_profit_valid_numeric"),
    ],
)
def test_enriched_orders_numeric_columns_valid_and_finite(enriched_orders, col_name):
    print(f"TC-19b :: Verify enriched_orders.{col_name} is non-null, non-NaN, and finite")
    bad_cnt = enriched_orders.filter(
        F.col(col_name).isNull()
        | F.isnan(F.col(col_name).cast("double"))
        | F.col(col_name).cast("double").isin(float("inf"), float("-inf"))
    ).count()
    assert bad_cnt == 0, f"[Invalid Numeric Metric] enriched_orders.{col_name} has {bad_cnt} null/NaN/Inf rows"


def test_enriched_orders_ship_date_on_or_after_order_date(enriched_orders):
    print("TC-20a :: Verify ship_date is on or after order_date")
    invalid_dates = enriched_orders.filter(F.col("ship_date") < F.col("order_date")).count()
    assert invalid_dates == 0, f"[Date Anomaly] Found {invalid_dates} orders where ship_date < order_date"


def test_enriched_orders_year_matches_order_date(enriched_orders):
    print("TC-20b :: Verify order_year matches year(order_date)")
    wrong_year = enriched_orders.filter(F.col("order_year") != F.year(F.col("order_date"))).count()
    assert wrong_year == 0, f"[Year Attribution Anomaly] Found {wrong_year} rows where order_year != year(order_date)"


def test_enriched_orders_quantity_strictly_positive(enriched_orders):
    print("TC-21a :: Verify enriched_orders.quantity is strictly positive")
    bad_qty = enriched_orders.filter(F.col("quantity") <= 0).count()
    assert bad_qty == 0, f"[Quantity Anomaly] Found {bad_qty} orders with quantity <= 0"


def test_enriched_orders_price_non_negative(enriched_orders):
    print("TC-21b :: Verify enriched_orders.price is non-negative")
    neg_price = enriched_orders.filter(F.col("price") < 0).count()
    assert neg_price == 0, f"[Price Anomaly] Found {neg_price} orders with negative price"


def test_enriched_orders_discount_within_valid_range(enriched_orders):
    print("TC-21c :: Verify enriched_orders.discount is within [0.0, 1.0]")
    bad_disc = enriched_orders.filter((F.col("discount") < 0.0) | (F.col("discount") > 1.0)).count()
    assert bad_disc == 0, f"[Discount Anomaly] Found {bad_disc} orders with discount outside [0.0, 1.0]"


def test_enriched_orders_profit_rounded_to_two_decimals(enriched_orders):
    print("TC-21d :: Verify enriched_orders.profit is rounded to 2 decimal places")
    unrounded = enriched_orders.filter(F.round(F.col("profit"), 2) != F.col("profit")).count()
    assert unrounded == 0, f"[Precision Anomaly] Found {unrounded} orders with profit not rounded to 2 decimals"


def test_enriched_orders_orphan_foreign_keys_preserved_as_unknown(raw_orders, enriched_customers, enriched_products, enriched_orders):
    print("TC-22 :: Verify orphan customer and product foreign keys retain 'Unknown' fallbacks")
    orphan_custs = (
        raw_orders.filter(F.col("order_id").isNotNull())
        .select(F.trim("customer_id").alias("customer_id")).distinct()
        .join(enriched_customers.select("customer_id"), on="customer_id", how="left_anti")
    )
    bad_cust_fallback = (
        enriched_orders.join(orphan_custs, on="customer_id", how="inner")
        .filter((F.col("customer_name") != "Unknown") | (F.col("country") != "Unknown"))
        .count()
    )
    assert bad_cust_fallback == 0, f"[Orphan Customer Error] {bad_cust_fallback} orphan customer orders lacked 'Unknown' fallback"

    orphan_prods = (
        raw_orders.filter(F.col("order_id").isNotNull())
        .select(F.trim("product_id").alias("product_id")).distinct()
        .join(enriched_products.select("product_id"), on="product_id", how="left_anti")
    )
    bad_prod_fallback = (
        enriched_orders.join(orphan_prods, on="product_id", how="inner")
        .filter((F.col("category") != "Unknown") | (F.col("sub_category") != "Unknown"))
        .count()
    )
    assert bad_prod_fallback == 0, f"[Orphan Product Error] {bad_prod_fallback} orphan product orders lacked 'Unknown' fallback"


# ==============================================================================
# 4. GOLD LAYER — PROFIT SUMMARY AGGREGATIONS & RECONCILIATIONS
# ==============================================================================

def test_profit_summary_is_populated(profit_summary):
    print("TC-23a :: Verify profit_summary table is populated")
    assert profit_summary.count() > 0, "[Empty Gold Table] e_commerce.profit_summary has 0 rows"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("year", id="profit_summary_year_not_null"),
        pytest.param("product_category", id="profit_summary_product_category_not_null"),
        pytest.param("product_sub_category", id="profit_summary_product_sub_category_not_null"),
        pytest.param("customer_id", id="profit_summary_customer_id_not_null"),
        pytest.param("customer_name", id="profit_summary_customer_name_not_null"),
    ],
)
def test_profit_summary_dimension_columns_no_nulls(profit_summary, col_name):
    print(f"TC-23b :: Verify profit_summary.{col_name} has no null values")
    null_cnt = profit_summary.filter(F.col(col_name).isNull()).count()
    assert null_cnt == 0, f"[Null Value] profit_summary.{col_name} has {null_cnt} null rows"


@pytest.mark.parametrize(
    "col_name",
    [
        pytest.param("total_profit", id="profit_summary_total_profit_valid_numeric"),
        pytest.param("total_quantity", id="profit_summary_total_quantity_valid_numeric"),
        pytest.param("order_count", id="profit_summary_order_count_valid_numeric"),
    ],
)
def test_profit_summary_numeric_metrics_valid_and_finite(profit_summary, col_name):
    print(f"TC-23c :: Verify profit_summary.{col_name} is non-null, non-NaN, and finite")
    bad_cnt = profit_summary.filter(
        F.col(col_name).isNull()
        | F.isnan(F.col(col_name).cast("double"))
        | F.col(col_name).cast("double").isin(float("inf"), float("-inf"))
    ).count()
    assert bad_cnt == 0, f"[Invalid Gold Metric] profit_summary.{col_name} has {bad_cnt} null/NaN/Inf rows"


def test_profit_summary_grain_uniqueness(profit_summary):
    print("TC-24a :: Verify profit_summary grain is unique")
    grain = ["year", "product_category", "product_sub_category", "customer_id"]
    total = profit_summary.count()
    distinct = profit_summary.select(grain).distinct().count()
    assert total == distinct, f"[Gold Grain Duplicate] Found {total - distinct} duplicate grain rows"


def test_profit_summary_non_negative_quantities_and_amounts(profit_summary):
    print("TC-24b :: Verify profit_summary quantities and amounts are non-negative")
    non_neg_cols = [c for c in ["total_amount", "total_sales", "amount", "total_quantity", "order_count"] if c in profit_summary.columns]
    for col_name in non_neg_cols:
        neg_cnt = profit_summary.filter(F.col(col_name) < 0).count()
        assert neg_cnt == 0, f"[Negative Value] Found {neg_cnt} rows in profit_summary with {col_name} < 0"


def test_profit_summary_reconciles_order_count_with_silver(enriched_orders, profit_summary):
    print("TC-25a :: Reconcile profit_summary order_count against enriched_orders")
    silver_orders = enriched_orders.count()
    gold_orders = profit_summary.agg(F.sum("order_count")).first()[0]
    assert gold_orders == silver_orders, f"[Order Count Mismatch] Silver={silver_orders}, Gold={gold_orders}"


def test_profit_summary_reconciles_total_quantity_with_silver(enriched_orders, profit_summary):
    print("TC-25b :: Reconcile profit_summary total_quantity against enriched_orders")
    silver_qty = enriched_orders.agg(F.sum("quantity")).first()[0]
    gold_qty = profit_summary.agg(F.sum("total_quantity")).first()[0]
    assert gold_qty == silver_qty, f"[Quantity Mismatch] Silver={silver_qty}, Gold={gold_qty}"


def test_profit_summary_reconciles_grand_total_profit_with_silver(enriched_orders, profit_summary):
    print("TC-25c :: Reconcile profit_summary grand total_profit against enriched_orders")
    silver_profit = round(enriched_orders.agg(F.sum("profit")).first()[0], 2)
    gold_profit = round(profit_summary.agg(F.sum("total_profit")).first()[0], 2)
    assert abs(silver_profit - gold_profit) <= 0.01, f"[Grand Profit Mismatch] Silver={silver_profit}, Gold={gold_profit}"


def test_profit_summary_reconciles_every_group_with_silver(enriched_orders, profit_summary):
    print("TC-26 :: Reconcile every (year, category, sub_category, customer_id) group with Silver")
    expected_groups = (
        enriched_orders.groupBy(
            F.col("order_year").alias("year"),
            F.col("category").alias("product_category"),
            F.col("sub_category").alias("product_sub_category"),
            F.col("customer_id"),
        )
        .agg(
            F.round(F.sum("profit"), 2).alias("exp_profit"),
            F.sum("quantity").alias("exp_qty"),
            F.count("order_id").alias("exp_orders"),
        )
    )

    mismatches = (
        expected_groups.alias("exp")
        .join(
            profit_summary.alias("act"),
            on=["year", "product_category", "product_sub_category", "customer_id"],
            how="full_outer",
        )
        .filter(
            F.col("exp.exp_profit").isNull()
            | F.col("act.total_profit").isNull()
            | (F.abs(F.col("exp.exp_profit") - F.col("act.total_profit")) > 0.01)
            | (F.col("exp.exp_qty") != F.col("act.total_quantity"))
            | (F.col("exp.exp_orders") != F.col("act.order_count"))
        )
        .count()
    )
    assert mismatches == 0, f"[Group Reconciliation Error] Found {mismatches} mismatched groups between Silver and Gold"


# ==============================================================================
# 5. DEFENSIVE SCHEMA & FILE ERROR CONTRACTS
# ==============================================================================

def test_clean_column_names_standardizes_headers(spark):
    print("TC-27 :: Verify clean_column_names converts headers to snake_case")
    df = spark.createDataFrame([(1, "A")], ["Sub-Category", "Price per product"])
    assert clean_column_names(df).columns == ["sub_category", "price_per_product"]


def test_enrich_customers_missing_column_raises_error(spark):
    print("TC-28a :: Verify enrich_customers raises ValueError on missing required columns")
    bad_df = spark.createDataFrame([("C-1", "Jane")], ["customer_id", "wrong_col"])
    with pytest.raises(ValueError, match="Missing required columns"):
        enrich_customers(bad_df)


def test_enrich_products_missing_column_raises_error(spark):
    print("TC-28b :: Verify enrich_products raises ValueError on missing required columns")
    bad_df = spark.createDataFrame([("P-1", "Tech")], ["product_id", "wrong_col"])
    with pytest.raises(ValueError, match="Missing required columns"):
        enrich_products(bad_df)


def test_enrich_orders_missing_column_raises_error(spark):
    print("TC-28c :: Verify enrich_orders raises ValueError on missing required columns")
    bad_ord = spark.createDataFrame([("O-1", "C-1")], ["order_id", "customer_id"])
    cust = spark.createDataFrame([("C-1", "Jane", "US")], ["customer_id", "customer_name", "country"])
    prod = spark.createDataFrame([("P-1", "Tech", "Phones")], ["product_id", "category", "sub_category"])
    with pytest.raises(ValueError, match="Missing required column"):
        enrich_orders(bad_ord, cust, prod)


def test_read_excel_missing_file_raises_error(spark, tmp_path):
    print("TC-28d :: Verify read_excel_file raises FileNotFoundError for missing file")
    with pytest.raises(FileNotFoundError, match="File not found"):
        read_excel_file(spark, str(tmp_path / "missing.xlsx"), "Worksheet", CUSTOMER_SCHEMA)