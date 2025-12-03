from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# Read the Parquet data back
# Notice we don't specify schema or partitions—Spark discovers them automatically!
verified_df = spark.read.parquet("/home/jovyan/work/output_data")

print("--- Reading Saved Data ---")
verified_df.show()

# Verify we can query just one partition efficiently
print("--- Querying Only USA (Optimized Read) ---")
verified_df.filter("country = 'USA'").show()