from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Init Spark (add config to suppress Hadoop issues if needed)
spark = SparkSession.builder \
    .appName("BigDataScalabilityDemo") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")  # Reduce logs

num_rows = 10_000_000

# Step 1: Generate large dataset
dates = spark.range(num_rows).select(
    date_from_unix_date((floor(rand() * 1095) + 19384).cast("int")).alias("date")  # 2023-01-01 to 2025-12-31 (~3 years)
)

# Random category (0-3 -> categories)
df = dates.withColumn("rand_cat", (rand() * 4).cast("int")) \
          .withColumn("category", 
                      when(col("rand_cat") == 0, "Electronics")
                      .when(col("rand_cat") == 1, "Clothing")
                      .when(col("rand_cat") == 2, "Books")
                      .otherwise("Furniture")) \
          .drop("rand_cat")

# Random sales, region, customer_id
df = df.withColumn("sales_amount", (100.0 + rand() * 900.0)) \
       .withColumn("rand_reg", (rand() * 4).cast("int")) \
       .withColumn("region", 
                   when(col("rand_reg") == 0, "North")
                   .when(col("rand_reg") == 1, "South")
                   .when(col("rand_reg") == 2, "East")
                   .otherwise("West")) \
       .withColumn("customer_id", sha1(concat(col("date"), col("region"), rand())).substr(1, 10)) \
       .drop("rand_reg")

print(f"Dataset created: {df.count():,} rows")  # ~10M, proves scale

# Step 2: Aggregations (fast on big data)
total_sales = df.agg(round(sum("sales_amount"), 0).alias("total_sales")).collect()[0]["total_sales"]
print(f"\nTotal Sales: ${total_sales:,.0f}")

print("\nTop Categories:")
df.groupBy("category").agg(round(sum("sales_amount"), 0).alias("sales")).orderBy(desc("sales")).show()

print("\nTop Regions:")
df.groupBy("region").agg(round(sum("sales_amount"), 0).alias("sales")).orderBy(desc("sales")).show()

print("\nMonthly Sales Stats:")
df.groupBy(year("date").alias("year"), month("date").alias("month")) \
  .agg(round(sum("sales_amount"), 0).alias("sales")) \
  .orderBy("year", "month") \
  .describe().select("summary", "year", "month", "sales").show()

spark.stop()
