from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    acks='all',
value_serializer=lambda v: json.dumps(v).encode('utf-8'))

roads = [
    "Bole Road",
    "Megenagna",
    "CMC",
    "Piassa",
    "Mexico",
    "Sarbet"
]

vehicle_types = [
    "Car",
    "Bus",
    "Truck",
    "Motorcycle"
]

print("Traffic producer started...")

while True:

    message = {
        "vehicle_id": random.randint(1000,9999),
        "road": random.choice(roads),
        "vehicle_type": random.choice(vehicle_types),
        "speed": random.randint(20,120),
        "lane": random.randint(1,4),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send("traffic", value=message)
    producer.flush()

    print(message)

    time.sleep(2)
