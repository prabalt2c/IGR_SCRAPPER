import os
import json
import time
from datetime import datetime
from typing import List, Dict
from google.cloud import pubsub_v1
from google.oauth2 import service_account
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# ===========================
# Configuration
# ===========================
from config import (
    GOOGLE_APPLICATION_CREDENTIALS,
    PROJECT_ID,
    TOPIC_NAME,
    SUBSCRIPTION_NAME,
    MONGO_URI,
    MONGO_DB,
    MONGO_COLLECTION,
    BATCH_SIZE,
    MAX_URLS_PER_BATCH,
    GCS_BUCKET_NAME
)

# ===========================
# Google Cloud Pub/Sub Setup
# ===========================


def setup_pubsub():
    """Setup Google Cloud Pub/Sub client and topic"""
    try:
        # Set credentials
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GOOGLE_APPLICATION_CREDENTIALS

        # Initialize publisher and subscriber clients
        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()

        # Get topic path
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

        # Create topic if it doesn't exist
        try:
            publisher.get_topic(request={"topic": topic_path})
            print(f"✅ Topic {TOPIC_NAME} already exists")
        except Exception:
            publisher.create_topic(request={"name": topic_path})
            print(f"✅ Created topic {TOPIC_NAME}")

        # Get subscription path
        subscription_path = subscriber.subscription_path(
            PROJECT_ID, SUBSCRIPTION_NAME)

        # Create subscription if it doesn't exist
        try:
            subscriber.get_subscription(
                request={"subscription": subscription_path})
            print(f"✅ Subscription {SUBSCRIPTION_NAME} already exists")
        except Exception:
            subscriber.create_subscription(
                request={"name": subscription_path, "topic": topic_path}
            )
            print(f"✅ Created subscription {SUBSCRIPTION_NAME}")

        return publisher, subscriber, topic_path, subscription_path

    except Exception as e:
        print(f"❌ Error setting up Pub/Sub: {e}")
        return None, None, None, None

# ===========================
# MongoDB Connection
# ===========================


def connect_to_mongodb():
    """Connect to MongoDB and return collection"""
    try:
        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB]
        collection = db[MONGO_COLLECTION]
        # Test connection
        client.admin.command('ismaster')
        print("✅ Connected to MongoDB successfully")
        return collection
    except PyMongoError as e:
        print(f"❌ MongoDB connection error: {e}")
        return None

# ===========================
# Fetch URLs from MongoDB
# ===========================


def fetch_urls_from_mongodb(collection, limit: int = None) -> List[Dict]:
    """Fetch URLs from MongoDB that need processing"""
    try:
        # Query for URLs that haven't been processed yet
        query = {
            "status": "urls-fetched",  # Only fetch URLs that are ready for processing
            "document_url": {"$exists": True}  # Ensure document_url exists
        }

        if limit:
            cursor = collection.find(query).limit(limit)
        else:
            cursor = collection.find(query)

        urls = list(cursor)
        print(f"✅ Fetched {len(urls)} URLs from MongoDB")
        return urls

    except Exception as e:
        print(f"❌ Error fetching URLs from MongoDB: {e}")
        return []

# ===========================
# Convert MongoDB Documents to JSON-Serializable Format
# ===========================


def convert_mongodb_doc_to_serializable(doc: Dict) -> Dict:
    """Convert MongoDB document to JSON-serializable format"""
    try:
        serializable = {}
        for key, value in doc.items():
            if key == "_id":
                # Convert ObjectId to string
                serializable[key] = str(value)
            elif isinstance(value, datetime):
                # Convert datetime to ISO string
                serializable[key] = value.isoformat()
            elif isinstance(value, (int, float, str, bool, type(None))):
                # These types are already JSON-serializable
                serializable[key] = value
            else:
                # Convert other types to string
                serializable[key] = str(value)
        return serializable
    except Exception as e:
        print(f"⚠️ Error converting document to serializable format: {e}")
        # Return a basic version with essential fields
        return {
            "url": str(doc.get("url", "")),
            "document_url": str(doc.get("document_url", "")),
            "year": str(doc.get("year", "")),
            "document_type": str(doc.get("document_type", "")),
            "village": str(doc.get("village", "")),
            "taluka": str(doc.get("taluka", ""))
        }

# ===========================
# Publish URLs to Pub/Sub
# ===========================


def publish_urls_to_pubsub(publisher, topic_path: str, urls: List[Dict], batch_size: int = 5):
    """Publish URLs to Pub/Sub in batches for IP rotation"""
    try:
        total_published = 0

        # Group URLs into batches for IP rotation
        for i in range(0, len(urls), batch_size):
            batch = urls[i:i + batch_size]
            batch_id = f"batch_{i//batch_size + 1}"

            print(f"\n📦 Publishing batch {batch_id} ({len(batch)} URLs)")

            # Convert MongoDB documents to JSON-serializable format
            serializable_batch = []
            for url_doc in batch:
                serializable_url = convert_mongodb_doc_to_serializable(url_doc)
                serializable_batch.append(serializable_url)

            print(
                f"   🔄 Converted {len(serializable_batch)} documents to serializable format")

            # Create batch message
            batch_message = {
                "batch_id": batch_id,
                "urls": serializable_batch,
                "batch_size": len(batch),
                "timestamp": datetime.now().isoformat(),
                "total_batches": (len(urls) + batch_size - 1) // batch_size,
                "current_batch": i//batch_size + 1
            }

            # Convert to JSON string with error handling
            try:
                message_data = json.dumps(
                    batch_message, ensure_ascii=False, default=str).encode("utf-8")
            except Exception as e:
                print(f"   ❌ JSON serialization error: {e}")
                print(
                    f"   🔄 Skipping batch {batch_id} due to serialization error")
                continue

            # Publish to Pub/Sub
            future = publisher.publish(topic_path, data=message_data)
            message_id = future.result()

            print(
                f"   ✅ Published batch {batch_id} with message ID: {message_id}")
            print(f"   📊 URLs in this batch: {len(batch)}")

            total_published += len(batch)

            # Small delay between batches
            time.sleep(0.5)

        print(
            f"\n🎉 Successfully published {total_published} URLs in {(len(urls) + batch_size - 1) // batch_size} batches")
        return total_published

    except Exception as e:
        print(f"❌ Error publishing to Pub/Sub: {e}")
        return 0

# ===========================
# Update MongoDB Status
# ===========================


def update_mongodb_status(collection, urls: List[Dict], new_status: str = "published-to-pubsub"):
    """Update MongoDB status for published URLs"""
    try:
        if urls is None or len(urls) == 0:
            return 0

        # Extract ObjectIds for bulk update
        url_ids = [url["_id"] for url in urls if "_id" in url]

        if url_ids:
            # Bulk update
            result = collection.update_many(
                {"_id": {"$in": url_ids}},
                {
                    "$set": {
                        "status": new_status,
                        "pubsub_published_at": datetime.now(),
                        "batch_processed": True
                    }
                }
            )

            print(
                f"✅ Updated {result.modified_count} documents in MongoDB to status: {new_status}")
            return result.modified_count

        return 0

    except Exception as e:
        print(f"❌ Error updating MongoDB status: {e}")
        return 0

# ===========================
# Main Function
# ===========================


def main():
    """Main function to publish URLs from MongoDB to Pub/Sub"""
    print("🚀 Starting URL Publisher for Google Cloud Pub/Sub")
    print("=" * 60)

    # Setup Pub/Sub
    publisher, subscriber, topic_path, subscription_path = setup_pubsub()
    if publisher is None:
        print("❌ Failed to setup Pub/Sub. Exiting...")
        return

    # Connect to MongoDB
    collection = connect_to_mongodb()
    if collection is None:
        print("❌ Failed to connect to MongoDB. Exiting...")
        return

    # Fetch URLs from MongoDB
    print(f"\n📥 Fetching URLs from MongoDB (max: {MAX_URLS_PER_BATCH})...")
    urls = fetch_urls_from_mongodb(collection, MAX_URLS_PER_BATCH)

    if urls is None or len(urls) == 0:
        print("⚠️ No URLs found in MongoDB to publish")
        return

    # Publish URLs to Pub/Sub
    print(f"\n📤 Publishing {len(urls)} URLs to Pub/Sub...")
    published_count = publish_urls_to_pubsub(
        publisher, topic_path, urls, BATCH_SIZE)

    if published_count > 0:
        # Update MongoDB status
        print(f"\n🔄 Updating MongoDB status...")
        update_mongodb_status(collection, urls)

        print(f"\n🎉 Successfully published {published_count} URLs to Pub/Sub!")
        print(f"📊 Batch size: {BATCH_SIZE} URLs per IP")
        print(f"📋 Topic: {TOPIC_NAME}")
        print(f"📥 Subscription: {SUBSCRIPTION_NAME}")
        print(f"🔗 Consumer script: fourbrowsers.py")
    else:
        print("❌ Failed to publish URLs to Pub/Sub")


# ===========================
# Run
# ===========================
if __name__ == "__main__":
    main()
