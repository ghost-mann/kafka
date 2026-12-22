from kafka import KafkaConsumer
import json
import os

consumer = KafkaConsumer(
    'currency_data',
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
    auto_offset_reset = 'latest',
    enable_auto_commit = True,
    group_id = 'currency_group',
    value_deserializer = lambda x : json.loads(x.decode('utf-8'))
)

print("Listening for currency data....")

for message in consumer:
    data = message.value
    print(f"Received currency data: {data}")
