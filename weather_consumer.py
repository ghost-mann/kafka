from kafka import KafkaConsumer
import json
import os

# Kafka consumer setup
consumer = KafkaConsumer(
    'weather_data',  # Topic name
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
    auto_offset_reset='latest',  # Or 'earliest' to read from beginning
    enable_auto_commit=True,
    group_id='weather_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening for weather data...")

for message in consumer:
    data = message.value
    print(f"Received weather data: {data}")
