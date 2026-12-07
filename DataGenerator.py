from datetime import datetime
import json
from pathlib import Path
import random
import sys
import time
from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_SENSORS_SAMPLE

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("DataGenerator is running... Press Ctrl+C to stop.")

try:
    while True:
        record = {
            "event_id": int(time.time()),
            "event_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "car_id": random.randint(1000001, 1000020),
            "speed": random.randint(0, 200),
            "rpm": random.randint(0, 8000),
            "gear": random.randint(1, 7)
        }

        producer.send(TOPIC_SENSORS_SAMPLE, value=record)
        print(f"Sending: {record}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping generator cleanly...")

    producer.flush()
    producer.close()

    print("Stopped.")