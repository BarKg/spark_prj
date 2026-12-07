from pathlib import Path
import sys
import pyspark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import CAR_MODELS_PATH
from schema import car_models_schema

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

df.write.mode("overwrite").parquet(CAR_MODELS_PATH)

spark.stop()