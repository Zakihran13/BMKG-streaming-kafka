from typing import Any

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

CONNECTION_STRING = "mongodb://admin:supersecretpassword@localhost:27017/"
DATABASE_NAME = "bmkg_data_lake"
COLLECTION_NAME = "weather_raw_api_responses"


def get_collection():
    print(f"Connecting to MongoDB at {CONNECTION_STRING}...")
    client = MongoClient(CONNECTION_STRING)
    try:
        # ping validates server availability without any write operation.
        client.admin.command("ping")
        print("✅ MongoDB connected!")
    except ConnectionFailure as exc:
        print("❌ MongoDB connection failed!")
        raise RuntimeError("MongoDB server is not available") from exc

    db = client[DATABASE_NAME]
    collection = db[COLLECTION_NAME]
    return client, collection


def insert_weather_document(document: dict[str, Any]):
    client, collection = get_collection()
    try:
        result = collection.insert_one(document)
        print(f"✅ Inserted into {DATABASE_NAME}.{COLLECTION_NAME}")
        return result.inserted_id
    except Exception as e:
        print(f"❌ MongoDB insert failed: {e}")
        raise
    finally:
        client.close()