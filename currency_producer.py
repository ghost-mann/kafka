import json
import os
import time

import requests
from kafka import KafkaProducer

coins = ['bitcoin', 'ethereum', 'ripple', 'solana']
vs_currency = 'usd'
url = 'https://api.coingecko.com/api/v3/simple/price'
params = {'ids': ','.join(coins), 'vs_currencies': vs_currency}

producer = KafkaProducer(
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# One request returns the price of every coin
while True:
    response = requests.get(url, params=params, timeout=10)

    if response.status_code == 200:
        data = response.json()
        producer.send('currency_data', value=data)
        print(f"Sent currency data to Kafka: {data}")
    else:
        print(f"Failed to fetch prices: {response.status_code}")

    time.sleep(30)  # stay within the public API's rate limit
