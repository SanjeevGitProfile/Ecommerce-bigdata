import os
import sys

# Explicitly point Spark to the current Python interpreter
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

print("Python executable:", sys.executable)

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("EcommerceETL")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

data = [
    (1, "Laptop", 55000),
    (2, "Mobile", 25000),
    (3, "Headphones", 2000)
]

df = spark.createDataFrame(
    data,
    ["product_id", "product_name", "price"]
)

df.show()

spark.stop()
