from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from pyspark.sql import types as T

car_models_schema = StructType([
    StructField("model_id", IntegerType(), False),
    StructField("car_brand", StringType(), True),
    StructField("car_model", StringType(), True)
])

ModelCreation_schema = StructType([
    StructField("color_id", IntegerType(), False),
    StructField("color_name", StringType(), True)
])

CarsGenerator_schema = StructType([
    StructField("car_id", IntegerType(), False),
    StructField("driver_id", IntegerType(), True),
    StructField("model_id", IntegerType(), True),
    StructField("color_id", IntegerType(), True)
])

Event_data_schema = StructType([
    StructField("event_id", IntegerType(), False),
    StructField("event_time", TimestampType(), True),
    StructField("car_id", IntegerType(), True),
    StructField("speed", IntegerType(), True),
    StructField("rpm", IntegerType(), True),
    StructField("gear", IntegerType(), True)
])

json_Event_data_schema = T.StructType([
    T.StructField("event_id", T.IntegerType(), False),
    T.StructField("event_time", T.TimestampType(), True),
    T.StructField("car_id", T.IntegerType(), True),
    T.StructField("speed", T.IntegerType(), True),
    T.StructField("rpm", T.IntegerType(), True),
    T.StructField("gear", T.IntegerType(), True)
])  

enriched_event_schema = T.StructType([
    # Origins fields (from the original event data)
    T.StructField("event_id", T.IntegerType(), False),
    T.StructField("event_time", T.TimestampType(), True),
    T.StructField("car_id", T.IntegerType(), True),
    T.StructField("speed", T.IntegerType(), True),
    T.StructField("rpm", T.IntegerType(), True),
    T.StructField("gear", T.IntegerType(), True),
    
    # Enriched fields (added from dimension tables and calculations)
    T.StructField("driver_id", T.IntegerType(), True),
    T.StructField("brand_name", T.StringType(), True),
    T.StructField("model_name", T.StringType(), True),
    T.StructField("color_name", T.StringType(), True),
    T.StructField("expected_gear", T.IntegerType(), True)
])