import asyncio
import json
from typing import Any

from confluent_kafka import Consumer

from bmkg_streaming_data.db.mongodb import insert_weather_documents_batch

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "bmkg.weather.raw"
KAFKA_GROUP_ID = "bmkg-mongodb-consumer-group"
BATCH_SIZE = 50  # Insert every 50 messages
BATCH_TIMEOUT = 5  # Or every 5 seconds, whichever comes first


async def consume_and_store_batched() -> None:
    """
    Consumer that batches messages from Kafka before inserting into MongoDB.
    This prevents database overload and improves insertion efficiency.
    """
    print(
        f"Starting batch consumer: bootstrap={KAFKA_BOOTSTRAP_SERVERS}, "
        f"topic={KAFKA_TOPIC}, batch_size={BATCH_SIZE}, timeout={BATCH_TIMEOUT}s"
    )

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": KAFKA_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )

    consumer.subscribe([KAFKA_TOPIC])
    print(f"✅ Listening to topic: {KAFKA_TOPIC}")

    batch: list[dict[str, Any]] = []
    last_insert_time = asyncio.get_event_loop().time()

    try:
        while True:
            current_time = asyncio.get_event_loop().time()
            should_flush = bool(batch) and (
                len(batch) >= BATCH_SIZE
                or (current_time - last_insert_time >= BATCH_TIMEOUT)
            )

            # Flush first when due. If flush fails, do not keep polling new messages.
            if should_flush:
                if await _insert_batch(batch):
                    batch = []
                    consumer.commit(asynchronous=False)
                    last_insert_time = asyncio.get_event_loop().time()
                else:
                    await asyncio.sleep(2)
                continue

            # Poll with a timeout
            msg = consumer.poll(timeout=0.5)

            if msg is None:
                await asyncio.sleep(0.1)
                continue

            if msg.error():
                print(f"❌ Consumer error: {msg.error()}")
                continue

            try:
                payload: Any = json.loads(msg.value().decode("utf-8"))
                batch.append(payload)

            except json.JSONDecodeError as e:
                print(f"❌ Failed to parse JSON: {e}")
            except Exception as e:
                print(f"❌ Error processing message: {e}")

    except KeyboardInterrupt:
        print("\n⏹️ Stopped by user")
        # Insert remaining messages
        if batch:
            print(f"Inserting {len(batch)} remaining messages...")
            if await _insert_batch(batch):
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


async def _insert_batch(batch: list[dict[str, Any]]) -> bool:
    """Helper function to insert a batch of documents."""
    if not batch:
        return True

    inserted_ids = insert_weather_documents_batch(batch)
    if inserted_ids:
        print(
            f"✅ Batch inserted: {len(inserted_ids)} documents "
            f"(IDs: {inserted_ids[:3]}{'...' if len(inserted_ids) > 3 else ''})"
        )
        return True
    else:
        print(f"❌ Failed to insert batch of {len(batch)} documents")
        return False


# Legacy function for backward compatibility
async def consume_and_store() -> None:
    """Wrapper to run the async consumer."""
    # asyncio.run(consume_and_store_batched())
    await consume_and_store_batched()
