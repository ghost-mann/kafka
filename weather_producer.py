import json
import os
import time

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer

# List of cities
cities = ['Nairobi', 'London', 'Paris', 'Sydney']

# OpenWeatherMap API key, read from .env
load_dotenv()
api_key = os.environ['WEATHER_API_KEY']

# Kafka producer setup
producer = KafkaProducer(
    bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Periodically fetch and send weather data for each city
while True:
    for city in cities:
        url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={api_key}&units=metric"
        response = requests.get(url)

        if response.status_code == 200:
            data = response.json()
            weather_data = {
                'city': data['name'],
                'description': data['weather'][0]['description'],
                'temperature': data['main']['temp'],
                'timestamp': time.time()
            }

            # Send to Kafka topic
            producer.send('weather_data', value=weather_data)
            print(f"Sent weather data to Kafka: {weather_data}")
        else:
            print(f"Error fetching data for {city}: {response.status_code}")

    time.sleep(60)  # Wait 60 seconds before fetching all cities again
