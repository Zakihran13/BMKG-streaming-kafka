import asyncio
import json
from typing import Any

from confluent_kafka import Producer

from bmkg_streaming_data.scrapper import Scrapper
from bmkg_streaming_data.rate_limiter import global_rate_limiter

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "bmkg.weather.raw"

def delivery_report(err: Exception | None, msg: Any) -> None:
    if err is not None:
        print(f"Message delivery failed: {err}")
        return

    print(
        f"Delivered to topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}"
    )


async def worker(
    worker_id: int,
    urls: list[str],
    poll_interval: int = 60,
) -> None:
    """
    Worker that fetches weather data from multiple URLs and publishes to Kafka.
    Respects global rate limiter to avoid API throttling.

    Args:
        worker_id: Unique identifier for the worker
        urls: List of URLs to fetch data from
        poll_interval: Interval in seconds between polling cycles
    """
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    scrappers = {url: Scrapper(url) for url in urls}

    print(f"🟢 Worker {worker_id} started with {len(urls)} URL(s)")

    while True:
        try:
            for url in urls:
                try:
                    # Apply rate limiting: max 15 requests per minute globally
                    await global_rate_limiter.acquire()

                    scrapper = scrappers[url]
                    raw_response = await scrapper.get_data()

                    if not raw_response:
                        print(f"⚠️  Worker {worker_id}: No data returned from {url}")
                        continue

                    # Validate and publish
                    payload = json.loads(raw_response)
                    producer.produce(
                        KAFKA_TOPIC,
                        key=payload.get("lokasi", {}).get("adm4", "unknown"),
                        value=json.dumps(payload).encode("utf-8"),
                        callback=delivery_report,
                    )

                    producer.poll(1)
                    print(
                        f"✅ Worker {worker_id}: Published data from "
                        f"{payload.get('lokasi', {}).get('adm4', 'unknown')}"
                    )

                except json.JSONDecodeError as e:
                    print(f"❌ Worker {worker_id}: JSON parsing error: {e}")
                except Exception as e:
                    print(f"❌ Worker {worker_id}: Error fetching {url}: {e}")

            # Flush producer and wait before next poll cycle
            producer.flush(5)
            print(
                f"⏳ Worker {worker_id}: Completed cycle, waiting {poll_interval}s "
                f"before next fetch..."
            )
            await asyncio.sleep(poll_interval)

        except Exception as e:
            print(f"❌ Worker {worker_id}: Unexpected error: {e}")
            await asyncio.sleep(5)


async def produce_weather_data(url: str) -> None:
    """Legacy function for backward compatibility."""
    await worker(worker_id=0, urls=[url], poll_interval=60)


