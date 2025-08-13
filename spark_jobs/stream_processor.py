from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType, IntegerType

# Define the schema for the incoming Kafka data
schema = StructType([
    StructField("meta", StructType([
        StructField("domain", StringType(), True)
    ]), True),
    StructField("server_name", StringType(), True),
    StructField("title", StringType(), True),
    StructField("bot", BooleanType(), True)
])

# Create a Spark session
spark = SparkSession \
    .builder \
    .appName("WikipediaStreamProcessor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Read from the Kafka topic
kafka_df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "wikipedia-edits") \
    .option("startingOffsets", "latest") \
    .load()

# Parse the JSON data from the Kafka 'value' column
value_df = kafka_df.select(from_json(col("value").cast("string"), schema).alias("value"))

# Flatten the DataFrame
flat_df = value_df.select(
    col("value.meta.domain").alias("domain"),
    col("value.bot").alias("is_bot")
)

# Perform a windowed aggregation: count edits per domain every 1 minute
windowed_counts = flat_df \
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("domain")
    ) \
    .agg(count("*").alias("edit_count")) \
    .orderBy(col("edit_count").desc())

# Write the output to the console
query = windowed_counts \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()