from kafka import KafkaProducer
import sys
sys.path.append("/home/developer")
import random
import time
import json
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='course-kafka:9092',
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

        producer.send('sensors-sample', value=record)
        print(f"Sending: {record}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping generator cleanly...")
    
    producer.flush()
    producer.close()
    
    print("Stopped.")