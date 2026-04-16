import os
import time
from typing import Any, Optional

from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.errors import AutoReconnect, ConnectionFailure, PyMongoError

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://admin:supersecretpassword@localhost:27017/?authSource=admin",
)
DB_NAME = os.getenv("MONGO_DB_NAME", "bmkg_data_lake")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION_NAME", "weather_raw_api_responses")

_client: Optional[MongoClient] = None


def _get_client() -> MongoClient:
    global _client
    if _client is None:
        _client = MongoClient(
            MONGO_URI,
            connectTimeoutMS=5000,
            serverSelectionTimeoutMS=5000,
            socketTimeoutMS=15000,
            maxPoolSize=50,
            retryWrites=True,
            appname="bmkg-live-data",
        )
    return _client


def _get_collection() -> Collection:
    client = _get_client()
    # Validate connection before write; this triggers reconnect if needed.
    client.admin.command("ping")
    return client[DB_NAME][COLLECTION_NAME]


def insert_weather_document(document: dict) -> Optional[Any]:
    """Insert a single weather document into MongoDB."""
    for attempt in range(1, 4):
        try:
            result = _get_collection().insert_one(document)
            return result.inserted_id
        except (AutoReconnect, ConnectionFailure) as exc:
            print(
                f"Mongo reconnect needed (single insert) attempt {attempt}/3: {exc}"
            )
            time.sleep(min(2**attempt, 5))
        except PyMongoError as exc:
            print(f"Error inserting document: {exc}")
            return None
    return None


def insert_weather_documents_batch(documents: list[dict]) -> Optional[list[Any]]:
    """
    Insert multiple weather documents into MongoDB in a batch.
    
    Args:
        documents: List of weather documents to insert
        
    Returns:
        List of inserted document IDs, or None if error
    """
    if not documents:
        return []

    for attempt in range(1, 6):
        try:
            result = _get_collection().insert_many(documents, ordered=False)
            return result.inserted_ids
        except (AutoReconnect, ConnectionFailure) as exc:
            print(
                f"Mongo reconnect needed (batch insert) attempt {attempt}/5: {exc}"
            )
            time.sleep(min(2**attempt, 10))
        except PyMongoError as exc:
            print(f"Error inserting batch documents: {exc}")
            return None

    print("Error inserting batch documents: Mongo unavailable after retries")
    return None
