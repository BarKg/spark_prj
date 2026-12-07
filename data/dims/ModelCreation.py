from pathlib import Path
import sys
import pyspark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import CAR_COLORS_PATH
from schema import ModelCreation_schema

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

df.write.mode("overwrite").parquet(CAR_COLORS_PATH)

spark.stop()