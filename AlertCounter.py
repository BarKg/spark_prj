from pathlib import Path
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import (
    ALERT_COUNTER_CHECKPOINT,
    ALERT_TRIGGER_INTERVAL,
    ALERT_WINDOW_DURATION,
    KAFKA_BOOTSTRAP_SERVERS,
    SPARK_KAFKA_PACKAGE,
    TOPIC_ALERT_DATA,
)
from schema import enriched_event_schema

spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName('AlertCounter') \
    .config('spark.jars.packages', SPARK_KAFKA_PACKAGE) \
    .getOrCreate()

stream_df = spark \
    .readStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", TOPIC_ALERT_DATA) \
    .option('startingOffsets', 'earliest') \
    .load() \
    .select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
    .withColumn('parsed_json', F.from_json(F.col('value'), enriched_event_schema)) \
    .select(F.col('parsed_json.*'))

aggregated_df = (
    parsed_df
    .withWatermark("event_time", ALERT_WINDOW_DURATION)
    .groupBy(F.window(F.col("event_time"), ALERT_WINDOW_DURATION))
    .agg(
        F.count("*").alias("num_of_rows"),
        F.sum(F.when(F.lower(F.col("color_name")) == "black", 1).otherwise(0)).alias("num_of_black"),
        F.sum(F.when(F.lower(F.col("color_name")) == "white", 1).otherwise(0)).alias("num_of_white"),
        F.sum(F.when(F.lower(F.col("color_name")) == "silver", 1).otherwise(0)).alias("num_of_silver"),
        F.max("speed").alias("maximum_speed"),
        F.max("gear").alias("maximum_gear"),
        F.max("rpm").alias("maximum_rpm"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "num_of_rows",
        "num_of_black",
        "num_of_white",
        "num_of_silver",
        "maximum_speed",
        "maximum_gear",
        "maximum_rpm",
    )
)

query = aggregated_df.writeStream \
    .format("console") \
    .outputMode("update") \
    .trigger(processingTime=ALERT_TRIGGER_INTERVAL) \
    .option("truncate", "false") \
    .option("checkpointLocation", ALERT_COUNTER_CHECKPOINT) \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping query...")
    query.stop()
finally:
    spark.stop()
