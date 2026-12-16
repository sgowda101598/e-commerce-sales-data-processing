import os
import openpyxl
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType
)

# Explicit schemas defined after inspecting source headers and sample rows.
# Assumption: Postal Code in Customer.xlsx is kept as StringType so leading zeros are not lost,
# and Order/Ship dates in Orders.json are read as StringType first so d/M/yyyy strings parse safely.
CUSTOMER_SCHEMA = StructType([
    StructField("Customer ID", StringType(), True),
    StructField("Customer Name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("address", StringType(), True),
    StructField("Segment", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Postal Code", StringType(), True),
    StructField("Region", StringType(), True),
])

PRODUCT_SCHEMA = StructType([
    StructField("Product ID", StringType(), True),
    StructField("Category", StringType(), True),
    StructField("Sub-Category", StringType(), True),
    StructField("Product Name", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Price per product", DoubleType(), True),
])

ORDER_SCHEMA = StructType([
    StructField("Row ID", IntegerType(), True),
    StructField("Order ID", StringType(), True),
    StructField("Order Date", StringType(), True),
    StructField("Ship Date", StringType(), True),
    StructField("Ship Mode", StringType(), True),
    StructField("Customer ID", StringType(), True),
    StructField("Product ID", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("Price", DoubleType(), True),
    StructField("Discount", DoubleType(), True),
    StructField("Profit", DoubleType(), True),
])


def clean_column_names(df: DataFrame) -> DataFrame:
    # Standardizing column names to lowercase snake_case for consistency across Delta tables
    for col_name in df.columns:
        new_name = col_name.strip().lower().replace(" ", "_").replace("-", "_")
        df = df.withColumnRenamed(col_name, new_name)
    return df


def read_excel_file(spark: SparkSession, path: str, sheet: str, schema: StructType) -> DataFrame:
    if not os.path.exists(path):
        raise FileNotFoundError(f"File not found: {path}")

    try:
        wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
        # Assumption: Customer data is stored in the 'Worksheet' tab of Customer.xlsx
        if sheet not in wb.sheetnames:
            raise ValueError(f"Sheet '{sheet}' not found in {path}")
        ws = wb[sheet]
        rows = list(ws.iter_rows(values_only=True))
        wb.close()

        # Skip header row and cast postal code (index 9) to string
        data_rows = []
        for row in rows[1:]:
            row_list = list(row)
            if row_list[9] is not None:
                row_list[9] = str(row_list[9])
            data_rows.append(tuple(row_list))

        return spark.createDataFrame(data_rows, schema=schema)
    except Exception as e:
        raise RuntimeError(f"Failed to read Excel file {path}: {e}")


def load_raw_data(spark: SparkSession, customer_path: str, products_path: str, orders_path: str):
    # Bronze Layer: Ingest source files exactly as-is without mutating raw values
    try:
        cust_df = clean_column_names(read_excel_file(spark, customer_path, "Worksheet", CUSTOMER_SCHEMA))
        prod_df = clean_column_names(
            spark.read.option("header", "true").schema(PRODUCT_SCHEMA).csv(products_path)
        )
        # Assumption: Orders.json is a multiline JSON array, so multiline=True is required
        ord_df = clean_column_names(
            spark.read.option("multiline", "true").schema(ORDER_SCHEMA).json(orders_path)
        )
        return cust_df, prod_df, ord_df
    except Exception as e:
        print(f"Error while loading source files: {e}")
        raise


def enrich_customers(cust_df: DataFrame) -> DataFrame:
    if "customer_id" not in cust_df.columns or "customer_name" not in cust_df.columns:
        raise ValueError("Missing required columns in customer DataFrame")

    # Observation & Assumption:
    # 1. Customer.xlsx has random digits/symbols injected into names (e.g., 'Gary567 Hansen', '[]-=;\'\'Becky Pak')
    #    and split words ('Ad.       ..am Hart'). Removing noise characters and collapsing split spaces.
    # 2. 8 customer rows had null names (emails are randomly generated and don't match names),
    #    so null/empty names are defaulted to 'Unknown' to preserve order records on join.
    clean_name = F.regexp_replace(F.col("customer_name"), r"[^a-zA-ZÀ-ÿ\s'\-]", "")
    clean_name = F.regexp_replace(clean_name, r"^[\s'\-]+|[\s'\-]+$", "")
    clean_name = F.regexp_replace(clean_name, r"(?<=[A-Za-zÀ-ÿ])\s+(?=[a-zà-ÿ])", "")
    clean_name = F.trim(F.regexp_replace(clean_name, r"\s+", " "))

    # Silver QA Remediation (TC-16):
    # Customer.xlsx contains 135 corrupt phone rows ('#ERROR!', '#VALUE!', negative numbers)
    # and 727 rows with extensions/symbols/country codes failing 9-10 digit format.
    # Cleaning in Silver only (preserving raw Bronze data):
    # 1. Map null, blank, '#' error, or negative '-' phone values to 'Unknown'.
    # 2. Strip trailing extensions (x1234 / ext 123) and non-digit symbols, strip leading '1' on 11-digit
    #    US numbers, and default any remaining non-9/10-digit values to 'Unknown'.
    has_phone = "phone" in cust_df.columns
    if has_phone:
        raw_phone = F.trim(F.col("phone").cast("string"))
        is_corrupt_phone = (
            raw_phone.isNull()
            | (raw_phone == "")
            | raw_phone.contains("#")
            | raw_phone.startswith("-")
        )
        phone_no_ext = F.regexp_replace(raw_phone, r"(?i)(ext\.?|x)\s*\d+$", "")
        digits_only = F.regexp_replace(phone_no_ext, r"[^0-9]", "")
        normalized_digits = F.when(
            (F.length(digits_only) == 11) & digits_only.startswith("1"),
            F.substring(digits_only, 2, 10),
        ).otherwise(digits_only)
        clean_phone_expr = (
            F.when(is_corrupt_phone, F.lit("Unknown"))
             .when(normalized_digits.rlike(r"^\d{9,10}$"), normalized_digits)
             .otherwise(F.lit("Unknown"))
        )

    df_out = (
        cust_df
        .filter(F.col("customer_id").isNotNull())
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn(
            "customer_name",
            F.when(F.col("customer_name").isNull() | (clean_name == ""), F.lit("Unknown"))
             .otherwise(F.initcap(clean_name))
        )
        .withColumn("country", F.coalesce(F.trim(F.col("country")), F.lit("Unknown")))
    )

    if has_phone:
        df_out = df_out.withColumn("phone", clean_phone_expr)

    return df_out.dropDuplicates(["customer_id"])


def enrich_products(prod_df: DataFrame) -> DataFrame:
    if "product_id" not in prod_df.columns or "category" not in prod_df.columns:
        raise ValueError("Missing required columns in product DataFrame")

    # Observation & Assumption:
    # 33 product_ids appear multiple times in Products.csv across different states with varying prices,
    # while category and sub_category remain identical per product_id. Deduplicating on product_id
    # before joining so order rows are not multiplied during enrichment.
    w = Window.partitionBy("product_id").orderBy("product_name")

    return (
        prod_df
        .filter(F.col("product_id").isNotNull())
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn", "state")
    )


def enrich_orders(ord_df: DataFrame, cust_df: DataFrame, prod_df: DataFrame) -> DataFrame:
    required = ["order_id", "order_date", "customer_id", "product_id", "profit"]
    for col_name in required:
        if col_name not in ord_df.columns:
            raise ValueError(f"Missing required column in orders: {col_name}")

    # Observation & Assumption:
    # 1. Dates in Orders.json use 'd/M/yyyy' format (e.g., '21/8/2016').
    # 2. Found 1 exact duplicate order line (US-2014-150119 / FUR-CH-10002965 with different row_id),
    #    so deduplicating across business columns while keeping legitimate split-quantity lines on the same order.
    # 3. Null profit values (if any) default to 0.0 before rounding to 2 decimal places.
    orders_clean = (
        ord_df
        .filter(F.col("order_id").isNotNull())
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("order_date", F.to_date(F.col("order_date"), "d/M/yyyy"))
        .withColumn("ship_date", F.to_date(F.col("ship_date"), "d/M/yyyy"))
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn("profit", F.round(F.coalesce(F.col("profit").cast("double"), F.lit(0.0)), 2))
        .dropDuplicates([
            "order_id", "order_date", "ship_date", "ship_mode",
            "customer_id", "product_id", "quantity", "price", "discount", "profit"
        ])
    )

    cust_small = cust_df.select("customer_id", "customer_name", "country")
    prod_small = prod_df.select("product_id", "category", "sub_category")

    # Observation & Assumption:
    # 44 product_ids present in Orders.json do not exist in Products.csv.
    # Using a LEFT JOIN and defaulting missing categories to 'Unknown' so no order profit is dropped.
    # Note: Another option is mapping the 6-char product_id prefix (e.g., 'FUR-CH' -> Furniture/Chairs)
    # as a fallback lookup, depending on business requirements.
    return (
        orders_clean
        .join(F.broadcast(cust_small), on="customer_id", how="left")
        .join(F.broadcast(prod_small), on="product_id", how="left")
        .withColumn("customer_name", F.coalesce(F.col("customer_name"), F.lit("Unknown")))
        .withColumn("country", F.coalesce(F.col("country"), F.lit("Unknown")))
        .withColumn("category", F.coalesce(F.col("category"), F.lit("Unknown")))
        .withColumn("sub_category", F.coalesce(F.col("sub_category"), F.lit("Unknown")))
    )


def build_profit_summary(enriched_orders: DataFrame) -> DataFrame:
    # Grouping by year, product category, sub-category, and customer (including customer_id to avoid
    # merging two different customers who might share the same name)
    return (
        enriched_orders
        .groupBy(
            F.col("order_year").alias("year"),
            F.col("category").alias("product_category"),
            F.col("sub_category").alias("product_sub_category"),
            F.col("customer_id"),
            F.col("customer_name"),
        )
        .agg(
            F.round(F.sum("profit"), 2).alias("total_profit"),
            F.sum("quantity").alias("total_quantity"),
            F.count("order_id").alias("order_count"),
        )
        .orderBy("year", "product_category", "product_sub_category", "customer_name")
    )