# Kafka streaming examples

Two small producer/consumer pairs that stream live API data through Apache Kafka.

| Topic | Producer | Source |
|---|---|---|
| `weather_data` | `weather_producer.py` | OpenWeatherMap: Nairobi, London, Paris, Sydney |
| `currency_data` | `currency_producer.py` | CoinGecko: BTC, ETH, XRP, SOL in USD |

## Run

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.0
pip install -r requirements.txt
cp .env.example .env   # add your OpenWeatherMap key

python currency_consumer.py   # terminal 1
python currency_producer.py   # terminal 2
```

The weather pair works the same way. Set `KAFKA_BOOTSTRAP` to use a broker other than `localhost:9092`.
