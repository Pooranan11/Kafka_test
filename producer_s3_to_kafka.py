import csv
import json
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "customers-raw"
CSV_FILE = "customers.csv"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

with open(CSV_FILE, newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        producer.send(TOPIC, value=row)

producer.flush()
producer.close()

print("Messages envoyés dans le topic customers-raw")