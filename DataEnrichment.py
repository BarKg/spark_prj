from pathlib import Path
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import (
    CAR_COLORS_PATH,
    CAR_MODELS_PATH,
    CARS_DATA_PATH,
    ENRICHMENT_CHECKPOINT,
    KAFKA_BOOTSTRAP_SERVERS,
    SPARK_KAFKA_PACKAGE,
    TOPIC_SAMPLES_ENRICHED,
    TOPIC_SENSORS_SAMPLE,
)
from schema import json_Event_data_schema

spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName('DataEnrichment') \
    .config('spark.jars.packages', SPARK_KAFKA_PACKAGE) \
    .getOrCreate()

stream_df = spark \
    .readStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", TOPIC_SENSORS_SAMPLE) \
    .option('startingOffsets', 'earliest') \
    .load() \
    .select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
    .withColumn('parsed_json', F.from_json(F.col('value'), json_Event_data_schema)) \
    .select(F.col('parsed_json.*'))

cars_data_df = spark.read.parquet(CARS_DATA_PATH)
cars_data_df.cache()
car_models_df = spark.read.parquet(CAR_MODELS_PATH)
car_models_df.cache()
car_colors_df = spark.read.parquet(CAR_COLORS_PATH)
car_colors_df.cache()

joined_df = parsed_df.join(cars_data_df, parsed_df.car_id == cars_data_df.car_id, 'left') \
    .join(car_models_df, cars_data_df.model_id == car_models_df.model_id, 'left') \
    .join(car_colors_df, cars_data_df.color_id == car_colors_df.color_id, 'left') \
    .select(
        parsed_df['*'],
        cars_data_df['driver_id'],
        car_models_df['car_brand'].alias('brand_name'),
        car_models_df['car_model'].alias('model_name'),
        car_colors_df['color_name'],
        F.round(parsed_df['speed'] / 30).cast(T.IntegerType()).alias('expected_gear')
    )

json_df = joined_df.select(F.to_json(F.struct("*")).alias('value'))

query = json_df \
    .writeStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", TOPIC_SAMPLES_ENRICHED) \
    .option('checkpointLocation', ENRICHMENT_CHECKPOINT) \
    .outputMode('append') \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping query...")
    query.stop()
finally:
    spark.stop()
