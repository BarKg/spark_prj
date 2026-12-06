import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
import sys
sys.path.append("/home/developer")
from ex.my_spark_project.schema import car_models_schema

data = [
    (1, "Mazda", "3"),
    (2, "Mazda", "6"),
    (3, "Toyota", "Corolla"),
    (4, "Hyundai", "i20"),
    (5, "Kia", "Sportage"),
    (6, "Kia", "Rio"),
    (7, "Kia", "Picanto")
]

spark = pyspark.sql.SparkSession.builder.master("local").appName('prj_model_creation').getOrCreate()

df = spark.createDataFrame(data, schema=car_models_schema)
print("\nDataFrame:")
df.show(7, truncate=False)
print("\nSchema:")
df.printSchema()

df.write.mode("overwrite").parquet("home/prj/data/dims/car_models/")

spark.stop()