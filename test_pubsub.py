#!/usr/bin/env python3
"""
Test script to verify Google Cloud Pub/Sub setup and connectivity
"""

import os
import json
from google.cloud import pubsub_v1
from google.oauth2 import service_account

# Configuration
GOOGLE_APPLICATION_CREDENTIALS = "ken-cloud-436408-tsbridge-sa.json"
PROJECT_ID = "ken-cloud-436408"
TOPIC_NAME = "igr-urls-topic"
SUBSCRIPTION_NAME = "igr-urls-subscription"


def test_pubsub_connection():
    """Test basic Pub/Sub connectivity and topic/subscription creation"""

    print("🧪 Testing Google Cloud Pub/Sub Connection")
    print("=" * 50)

    try:
        # Set credentials
        if not os.path.exists(GOOGLE_APPLICATION_CREDENTIALS):
            print(
                f"❌ Credentials file not found: {GOOGLE_APPLICATION_CREDENTIALS}")
            return False

        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GOOGLE_APPLICATION_CREDENTIALS
        print(f"✅ Credentials file found: {GOOGLE_APPLICATION_CREDENTIALS}")

        # Initialize clients
        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()
        print("✅ Pub/Sub clients initialized")

        # Test topic operations
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
        print(f"📋 Topic path: {topic_path}")

        # Create topic if it doesn't exist
        try:
            topic = publisher.get_topic(request={"topic": topic_path})
            print(f"✅ Topic '{TOPIC_NAME}' already exists")
        except Exception:
            topic = publisher.create_topic(request={"name": topic_path})
            print(f"✅ Topic '{TOPIC_NAME}' created successfully")

        # Test subscription operations
        subscription_path = subscriber.subscription_path(
            PROJECT_ID, SUBSCRIPTION_NAME)
        print(f"📥 Subscription path: {subscription_path}")

        # Create subscription if it doesn't exist
        try:
            subscription = subscriber.get_subscription(
                request={"subscription": subscription_path})
            print(f"✅ Subscription '{SUBSCRIPTION_NAME}' already exists")
        except Exception:
            subscription = subscriber.create_subscription(
                request={"name": subscription_path, "topic": topic_path}
            )
            print(f"✅ Subscription '{SUBSCRIPTION_NAME}' created successfully")

        # Test publishing a simple message
        test_message = {
            "test": True,
            "message": "Hello from IGR Pub/Sub test",
            "timestamp": "2024-12-01T12:00:00Z"
        }

        message_data = json.dumps(test_message).encode("utf-8")
        future = publisher.publish(topic_path, data=message_data)
        message_id = future.result()
        print(f"✅ Test message published with ID: {message_id}")

        # Test subscription pull (non-blocking)
        try:
            response = subscriber.pull(
                request={
                    "subscription": subscription_path,
                    "max_messages": 1,
                }
            )

            if response.received_messages:
                message = response.received_messages[0]
                print(
                    f"✅ Test message received: {message.message.data.decode()}")

                # Acknowledge the message
                subscriber.acknowledge(
                    request={
                        "subscription": subscription_path,
                        "ack_ids": [message.ack_id],
                    }
                )
                print("✅ Test message acknowledged")
            else:
                print("⚠️ No messages received (this is normal for new subscriptions)")

        except Exception as e:
            print(f"⚠️ Could not pull test message: {e}")

        print("\n🎉 Pub/Sub connection test completed successfully!")
        return True

    except Exception as e:
        print(f"❌ Pub/Sub connection test failed: {e}")
        return False


def test_mongodb_connection():
    """Test MongoDB connection"""

    print("\n🧪 Testing MongoDB Connection")
    print("=" * 40)

    try:
        from pymongo import MongoClient
        from pymongo.errors import PyMongoError

        MONGO_URI = "mongodb+srv://varshinir:6xTu4HjqF010zk3D@realm.bkeia.mongodb.net/test?retryWrites=true&w=majority"
        MONGO_DB = "test"
        MONGO_COLLECTION = "urls3"

        client = MongoClient(MONGO_URI)
        db = client[MONGO_DB]
        collection = db[MONGO_COLLECTION]

        # Test connection
        client.admin.command('ismaster')
        print("✅ MongoDB connection successful")

        # Test collection access
        count = collection.count_documents({})
        print(f"✅ Collection '{MONGO_COLLECTION}' accessible")
        print(f"📊 Document count: {count}")

        # Test query for URLs ready for Pub/Sub
        ready_urls = collection.count_documents({"status": "urls-fetched"})
        print(f"📤 URLs ready for Pub/Sub: {ready_urls}")

        return True

    except Exception as e:
        print(f"❌ MongoDB connection test failed: {e}")
        return False


def main():
    """Run all tests"""

    print("🚀 IGR Pub/Sub System Test Suite")
    print("=" * 50)

    # Test Pub/Sub
    pubsub_success = test_pubsub_connection()

    # Test MongoDB
    mongo_success = test_mongodb_connection()

    # Summary
    print("\n📊 Test Results Summary")
    print("=" * 30)
    print(f"Google Cloud Pub/Sub: {'✅ PASS' if pubsub_success else '❌ FAIL'}")
    print(f"MongoDB Connection: {'✅ PASS' if mongo_success else '❌ FAIL'}")

    if pubsub_success and mongo_success:
        print("\n🎉 All tests passed! System is ready to use.")
        print("\nNext steps:")
        print("1. Run 'python linksmongo.py' to fetch URLs")
        print("2. Run 'python pubsub_publisher.py' to publish URLs")
        print("3. Run 'python fourbrowsers_pubsub.py' to process URLs")
    else:
        print("\n⚠️ Some tests failed. Please check the errors above.")
        print("Make sure:")
        print("- Google Cloud credentials are correct")
        print("- Pub/Sub API is enabled")
        print("- MongoDB connection details are correct")


if __name__ == "__main__":
    main()
