from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import os

# Initialize Spark (Local Mode is default here)
spark = SparkSession.builder \
    .appName("EcommerceAnalytics") \
    .config("spark.sql.shuffle.partitions", "5") \
    .getOrCreate()

# Define Schema
schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp_str", StringType(), True), # Read as string first
    StructField("country", StringType(), True)
])

# Dummy Data
data = [
    ("T1", "U1", "Electronics", 1200.00, "2023-10-01 10:00:00", "USA"),
    ("T2", "U2", "Books", 25.00, "2023-10-01 10:05:00", "UK"),
    ("T3", "U1", "Electronics", 45.00, "2023-10-01 10:10:00", "USA"),
    ("T4", "U3", "Clothing", 60.00, "2023-10-01 10:15:00", "USA"),
    ("T5", "U2", "Books", 15.00, "2023-10-01 10:20:00", "UK"),
]

print("Processing data...")
# Create DataFrame
raw_df = spark.createDataFrame(data, schema)

# Transform
df = raw_df.withColumn("timestamp", F.to_timestamp("timestamp_str"))
cleaned_df = df.filter(F.col("amount") > 10)

# Window Function (Running Total)
window_spec = Window.partitionBy("user_id").orderBy("timestamp")
enriched_df = cleaned_df.withColumn("running_total_spend", F.sum("amount").over(window_spec))

# Show results
print("--- Results ---")
enriched_df.show()

# Write to Output (Parquet)
output_path = "/home/jovyan/work/output_data"
enriched_df.write.mode("overwrite").partitionBy("country").parquet(output_path)
print(f"Data written to {output_path}")

spark.stop()