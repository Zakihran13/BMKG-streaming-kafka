# BMKG Kafka to MongoDB (Producer-Consumer)

This project streams BMKG weather data to Kafka, then consumes it and stores the raw JSON into MongoDB.

## Architecture

1. `producer.py`
   - Calls BMKG API.
   - Validates JSON.
   - Publishes payload to Kafka topic `bmkg.weather.raw`.
2. `consumer.py`
   - Subscribes to topic `bmkg.weather.raw`.
   - Reads each message.
   - Inserts message into MongoDB collection `weather_raw_api_responses`.

## Prerequisites

- Docker Desktop running
- Python 3.12+
- Poetry installed

## 1) Start Kafka (from your existing docker-compose.yaml)

```bash
docker compose up -d kafka
```

Your Kafka broker will be on `localhost:9092`.

## 2) Start MongoDB (one-liner)

If you do not already have MongoDB running:

```bash
docker run -d --name mongodb -p 27017:27017 -e MONGO_INITDB_ROOT_USERNAME=admin -e MONGO_INITDB_ROOT_PASSWORD=supersecretpassword mongo:7
```

## 3) Install Python dependencies

```bash
poetry install
```

## 4) Run consumer first

Open terminal 1:

```bash
poetry run python -m bmkg_live_data.consumer
```

You should see: `Listening to topic: bmkg.weather.raw`

## 5) Run producer

Open terminal 2:

```bash
poetry run python -m bmkg_live_data.producer
```

You should see delivery output and, in consumer terminal, inserted document IDs.

## 6) Verify MongoDB insert

Connect with Mongo shell or Compass and check:

- Database: `bmkg_data_lake`
- Collection: `weather_raw_api_responses`

Example Mongo shell commands:

```javascript
use bmkg_data_lake
db.weather_raw_api_responses.findOne()
```

## Notes for your `test.json`

Your `test.json` structure is already valid for this flow. Kafka message value is the full BMKG JSON payload (same shape as `test.json`).

If you want to test without live API, you can replace producer payload with local file content later.
