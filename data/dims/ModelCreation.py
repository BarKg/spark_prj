import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
import sys
sys.path.append("/home/developer")
from ex.my_spark_project.schema import ModelCreation_schema 

data = [
    (1, "Black"),
    (2, "Red"),
    (3, "Grey"),
    (4, "White"),
    (5, "Green"),
    (6, "Blue"),
    (7, "Pink")
]

spark = pyspark.sql.SparkSession.builder.master("local").appName('prj_ModelCreation').getOrCreate()

df = spark.createDataFrame(data, schema=ModelCreation_schema)
print("\nDataFrame:")
df.show(7, truncate=False)
print("\nSchema:")
df.printSchema()

df.write.mode("overwrite").parquet("home/prj/data/dims/car_colors/")

spark.stop()