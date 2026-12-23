
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

from spark_session import create_spark_session


ROOT = Path(__file__).resolve().parent.parent

RAW = ROOT / "data" / "raw"
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"


# --------------------------------------------------
# 1. Define schemas
# --------------------------------------------------

schemas = {
    "customers": StructType([
        StructField("customer_id", IntegerType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        StructField("gender", StringType()),
        StructField("city", StringType()),
        StructField("state", StringType()),
        StructField("created_at", StringType()),
    ]),

    "products": StructType([
        StructField("product_id", IntegerType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("price", DoubleType()),
        StructField("stock", IntegerType()),
        StructField("created_at", StringType()),
    ]),

    "orders": StructType([
        StructField("order_id", IntegerType()),
        StructField("customer_id", IntegerType()),
        StructField("order_date", StringType()),
        StructField("order_status", StringType()),
    ]),

    "order_items": StructType([
        StructField("item_id", IntegerType()),
        StructField("order_id", IntegerType()),
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
    ]),

    "payments": StructType([
        StructField("payment_id", IntegerType()),
        StructField("order_id", IntegerType()),
        StructField("amount", DoubleType()),
        StructField("payment_method", StringType()),
        StructField("payment_status", StringType()),
        StructField("payment_date", StringType()),
    ]),
}


# --------------------------------------------------
# 2. Read raw CSV files
# --------------------------------------------------

def read_raw_data(spark):
    data = {}

    for name, schema in schemas.items():
        filepath = str(RAW / f"{name}.csv")

        data[name] = (
            spark.read
            .option("header", True)
            .schema(schema)
            .csv(filepath)
        )

        print(f"Loaded {name}: {data[name].count()} rows")

    return data


# --------------------------------------------------
# 3. Bronze layer
# --------------------------------------------------

def create_bronze(data):
    for name, df in data.items():
        bronze_df = df.withColumn(
            "ingested_at", F.current_timestamp()
        )

        output = str(BRONZE / name)

        bronze_df.write.mode("overwrite").parquet(output)

        print(f"Bronze created: {name}")


# --------------------------------------------------
# 4. Silver layer
# --------------------------------------------------

def create_silver(data):
    customers = (
        data["customers"]
        .dropDuplicates(["customer_id"])
        .withColumn("first_name", F.trim("first_name"))
        .withColumn("last_name", F.trim("last_name"))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("city", F.trim("city"))
        .withColumn("state", F.trim("state"))
        .withColumn("created_at", F.to_timestamp("created_at"))
        .filter(
            F.col("customer_id").isNotNull()
            & F.col("email").isNotNull()
        )
    )

    products = (
        data["products"]
        .dropDuplicates(["product_id"])
        .withColumn("product_name", F.trim("product_name"))
        .withColumn("category", F.trim("category"))
        .withColumn("created_at", F.to_timestamp("created_at"))
        .filter(
            F.col("product_id").isNotNull()
            & (F.col("price") >= 0)
            & (F.col("stock") >= 0)
        )
    )

    orders = (
        data["orders"]
        .dropDuplicates(["order_id"])
        .withColumn("order_date", F.to_timestamp("order_date"))
        .withColumn("order_status", F.lower(F.trim("order_status")))
        .filter(
            F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("order_date").isNotNull()
        )
    )

    order_items = (
        data["order_items"]
        .dropDuplicates(["item_id"])
        .filter(
            F.col("item_id").isNotNull()
            & (F.col("quantity") > 0)
            & (F.col("unit_price") >= 0)
        )
    )

    payments = (
        data["payments"]
        .dropDuplicates(["payment_id"])
        .withColumn("payment_date", F.to_timestamp("payment_date"))
        .withColumn("payment_status", F.lower(F.trim("payment_status")))
        .filter(
            F.col("payment_id").isNotNull()
            & F.col("order_id").isNotNull()
            & (F.col("amount") >= 0)
        )
    )

    # Enforce referential integrity.
    valid_customers = customers.select("customer_id")
    valid_products = products.select("product_id")
    valid_orders = orders.select("order_id")

    orders = orders.join(
        valid_customers, "customer_id", "inner"
    )

    order_items = (
        order_items
        .join(valid_orders, "order_id", "inner")
        .join(valid_products, "product_id", "inner")
    )

    payments = payments.join(
        valid_orders, "order_id", "inner"
    )

    cleaned = {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items,
        "payments": payments,
    }

    for name, df in cleaned.items():
        output = str(SILVER / name)
        df.write.mode("overwrite").parquet(output)
        print(f"Silver created: {name} - {df.count()} rows")

    return cleaned


# --------------------------------------------------
# 5. Gold layer
# --------------------------------------------------

def create_gold(data):
    customers = data["customers"]
    products = data["products"]
    orders = data["orders"]
    items = data["order_items"]
    payments = data["payments"]

    # One payment record per order is assumed for this dataset.
    successful_payments = (
        payments
        .filter(F.col("payment_status") == "success")
        .select("order_id", "amount")
    )

    # Revenue per order: aggregate items BEFORE joining payments.
    order_totals = (
        items
        .groupBy("order_id")
        .agg(
            F.sum(
                F.col("quantity") * F.col("unit_price")
            ).alias("item_revenue")
        )
    )

    order_revenue = (
        orders
        .join(order_totals, "order_id", "inner")
        .join(successful_payments, "order_id", "inner")
        .select(
            "order_id",
            "customer_id",
            "order_date",
            F.col("amount").alias("revenue")
        )
    )

    # Daily sales
    daily_sales = (
        order_revenue
        .withColumn("sales_date", F.to_date("order_date"))
        .groupBy("sales_date")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("revenue").alias("total_revenue")
        )
    )

    # Category sales
    category_sales = (
        items
        .join(orders, "order_id")
        .join(successful_payments.select("order_id"), "order_id")
        .join(products, "product_id")
        .groupBy("category")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum(
                F.col("quantity") * F.col("unit_price")
            ).alias("total_revenue")
        )
    )

    # Customer sales
    customer_sales = (
        order_revenue
        .groupBy("customer_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("revenue").alias("total_spent")
        )
        .join(customers, "customer_id")
        .select(
            "customer_id", "first_name", "last_name",
            "city", "state", "total_orders", "total_spent"
        )
    )

    gold_tables = {
        "daily_sales": daily_sales,
        "category_sales": category_sales,
        "customer_sales": customer_sales,
    }

    # Partition daily sales by year and month.
    daily_sales = (
        daily_sales
        .withColumn("order_year", F.year("sales_date"))
        .withColumn("order_month", F.month("sales_date"))
    )

    gold_tables["daily_sales"] = daily_sales

    for name, df in gold_tables.items():
        output = str(GOLD / name)

        if name == "daily_sales":
            (
                df.write
                .mode("overwrite")
                .partitionBy("order_year", "order_month")
                .parquet(output)
            )
        else:
            df.write.mode("overwrite").parquet(output)

        print(f"Gold created: {name}")


# --------------------------------------------------
# 6. Main execution
# --------------------------------------------------

def main():
    spark = create_spark_session()

    try:
        raw_data = read_raw_data(spark)

        create_bronze(raw_data)

        silver_data = create_silver(raw_data)

        create_gold(silver_data)

        print("\nETL PIPELINE COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
