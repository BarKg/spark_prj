import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
import sys
sys.path.append("/home/developer")
from ex.my_spark_project.schema import CarsGenerator_schema
# import random

# # יצירת 20 מזהיי car_id ייחודיים בני 7 ספרות (בין 1,000,000 ל-9,999,999)
# unique_car_ids = set()
# while len(unique_car_ids) < 20:
#     unique_car_ids.add(random.randint(1000000, 9999999))

# #  יצירת רשימת הנתונים עבור 20 מכוניות
# cars_data = []
# for car_id in unique_car_ids:
#     driver_id = random.randint(100000000, 999999999)  # 9 ספרות
#     model_id = random.randint(1, 7)                     # בין 1 ל-7
#     color_id = random.randint(1, 7)                     # בין 1 ל-7
    
# cars_data.append((car_id, driver_id, model_id, color_id))

CARS_DATA = [
    (1000001, 123456789, 1, 4),
    (1000002, 234567890, 2, 1),
    (1000003, 345678901, 3, 3),
    (1000004, 456789012, 4, 2),
    (1000005, 567890123, 5, 5),
    (1000006, 678901234, 6, 6),
    (1000007, 789012345, 7, 7),
    (1000008, 890123456, 1, 2),
    (1000009, 901234567, 3, 4),
    (1000010, 112233445, 2, 1),
    (1000011, 223344556, 5, 3),
    (1000012, 334455667, 4, 6),
    (1000013, 445566778, 6, 5),
    (1000014, 556677889, 7, 7),
    (1000015, 667788990, 1, 1),
    (1000016, 778899001, 2, 4),
    (1000017, 889900112, 3, 2),
    (1000018, 990011223, 4, 3),
    (1000019, 102938475, 5, 6),
    (1000020, 564738291, 6, 4)
]

spark = pyspark.sql.SparkSession.builder.master("local").appName('prj_CarsGenerator').getOrCreate()

df = spark.createDataFrame(CARS_DATA, schema=CarsGenerator_schema)
print("\nDataFrame:")
df.show(7, truncate=False)
print("\nSchema:")
df.printSchema()

df.write.mode("overwrite").parquet("home/prj/data/dims/CarsGenerator/")

spark.stop()