import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

regions = ["North", "South", "East", "West"]

products = [
    "Laptop",
    "Phone",
    "Tablet",
    "Monitor",
    "Keyboard"
]

print("Starting to send live sales events... Press Ctrl+C to stop.")

while True:
    event = {
        "region": random.choice(regions),
        "product": random.choice(products),
        "amount": round(random.uniform(500, 50000), 2),
        "event_time": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send("sales-events", event)

    print("Sent:", event)

    time.sleep(1)