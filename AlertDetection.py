from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import sys
sys.path.append("/home/developer")
from ex.my_spark_project.schema import enriched_event_schema 

spark = SparkSession \
    .builder \
    .master("local[*]") \
    .appName('AlertDetection') \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .getOrCreate()

stream_df = spark \
    .readStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("subscribe", "samples-enriched") \
    .option('startingOffsets', 'earliest') \
    .load() \
    .select(F.col('value').cast(T.StringType()))

parsed_df = stream_df \
    .withColumn('parsed_json', F.from_json(F.col('value'), enriched_event_schema)) \
    .select(F.col('parsed_json.*'))

joined_df = parsed_df.filter( 
    (F.col('speed') > 120) | 
        (F.col('expected_gear') != F.col('gear')) | 
        (F.col('rpm') > 6000)
)
            
json_df = joined_df.select(F.to_json(F.struct("*")).alias('value'))

query = json_df \
    .writeStream \
    .format('kafka') \
    .option("kafka.bootstrap.servers", "course-kafka:9092") \
    .option("topic", "alert-data") \
    .option('checkpointLocation', '/tmp/checkpoints/prj/alert_detection') \
    .outputMode('append') \
    .start()

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping query...")
    query.stop()
