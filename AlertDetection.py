from pathlib import Path
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import (
    ALERT_DETECTION_CHECKPOINT,
    KAFKA_BOOTSTRAP_SERVERS,
    SPARK_KAFKA_PACKAGE,
    TOPIC_ALERT_DATA,
    TOPIC_SAMPLES_ENRICHED,
)
from schema import enriched_event_schema

spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName('AlertDetection') \
    .config('spark.jars.packages', SPARK_KAFKA_PACKAGE) \
    .getOrCreate()

stream_df = spark \
    .readStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", TOPIC_SAMPLES_ENRICHED) \
    .option('startingOffsets', 'earliest') \
    .load() \
    .select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
    .withColumn('parsed_json', F.from_json(F.col('value'), enriched_event_schema)) \
    .select(F.col('parsed_json.*'))

alerts_df = parsed_df.filter(
    (F.col('speed') > 120) |
    (F.col('expected_gear') != F.col('gear')) |
    (F.col('rpm') > 6000)
)

json_df = alerts_df.select(F.to_json(F.struct("*")).alias('value'))

query = json_df \
    .writeStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", TOPIC_ALERT_DATA) \
    .option('checkpointLocation', ALERT_DETECTION_CHECKPOINT) \
    .outputMode('append') \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping query...")
    query.stop()
finally:
    spark.stop()
