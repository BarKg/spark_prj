import os
from pathlib import Path

# Project root directory (works regardless of where the repo is cloned)
BASE_DIR = Path(__file__).resolve().parent

# Local storage paths (Parquet dimension tables & Spark checkpoints)
DIMS_DIR = BASE_DIR / "output" / "dims"
CAR_MODELS_PATH = str(DIMS_DIR / "car_models")
CAR_COLORS_PATH = str(DIMS_DIR / "car_colors")
CARS_DATA_PATH = str(DIMS_DIR / "cars")

CHECKPOINTS_DIR = BASE_DIR / "checkpoints"
ENRICHMENT_CHECKPOINT = str(CHECKPOINTS_DIR / "sensors_enrichment")
ALERT_DETECTION_CHECKPOINT = str(CHECKPOINTS_DIR / "alert_detection")
ALERT_COUNTER_CHECKPOINT = str(CHECKPOINTS_DIR / "alert_counter")

# Kafka & Spark settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "course-kafka:9092")
SPARK_KAFKA_PACKAGE = os.getenv(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
)

# Kafka topics
TOPIC_SENSORS_SAMPLE = "sensors-sample"
TOPIC_SAMPLES_ENRICHED = "samples-enriched"
TOPIC_ALERT_DATA = "alert-data"

# Streaming settings
ALERT_WINDOW_DURATION = "15 minutes"
ALERT_TRIGGER_INTERVAL = "5 seconds"
