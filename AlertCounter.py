from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import sys
sys.path.append("/home/developer")
from ex.my_spark_project.schema import enriched_event_schema 

spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName('AlertCounter') \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .getOrCreate()

stream_df = spark \
    .readStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("subscribe", "alert-data") \
    .option('startingOffsets', 'earliest') \
    .load() \
    .select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
    .withColumn('parsed_json', F.from_json(F.col('value'), enriched_event_schema)) \
    .select(F.col('parsed_json.*'))

aggregated_df = parsed_df.agg(
    F.count("*").alias("num_of_rows"),
    F.sum(F.when(F.lower(F.col("color_name")) == "black", 1).otherwise(0)).alias("num_of_black"),
    F.sum(F.when(F.lower(F.col("color_name")) == "white", 1).otherwise(0)).alias("num_of_white"),
    F.sum(F.when(F.lower(F.col("color_name")) == "silver", 1).otherwise(0)).alias("num_of_silver"),
    F.max("speed").alias("maximum_speed"),
    F.max("gear").alias("maximum_gear"),
    F.max("rpm").alias("maximum_rpm")
)

query = aggregated_df.writeStream \
    .format("console") \
    .outputMode("complete") \
    .trigger(processingTime="5 seconds") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/tmp/checkpoints/prj/alert_counter") \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping query...")
    query.stop()
