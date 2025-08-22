#!/usr/bin/env python3
"""
Setup script for Google Cloud Pub/Sub topic and subscription
"""

import os
from google.cloud import pubsub_v1
from google.oauth2 import service_account

# Configuration
GOOGLE_APPLICATION_CREDENTIALS = "realm-cloud-465308-3a987e6daba3.json"
PROJECT_ID = "realm-cloud-465308"
TOPIC_NAME = "igr-urls-topic"
SUBSCRIPTION_NAME = "igr-urls-subscription"


def setup_pubsub():
    """Setup Google Cloud Pub/Sub topic and subscription"""
    try:
        # Set credentials
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GOOGLE_APPLICATION_CREDENTIALS

        # Initialize publisher and subscriber clients
        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()

        # Get topic path
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)
        subscription_path = subscriber.subscription_path(
            PROJECT_ID, SUBSCRIPTION_NAME)

        print(f"🔧 Setting up Pub/Sub for project: {PROJECT_ID}")
        print(f"📤 Topic: {TOPIC_NAME}")
        print(f"📥 Subscription: {SUBSCRIPTION_NAME}")
        print("=" * 50)

        # Create topic if it doesn't exist
        try:
            publisher.get_topic(request={"topic": topic_path})
            print(f"✅ Topic '{TOPIC_NAME}' already exists")
        except Exception:
            topic = publisher.create_topic(request={"name": topic_path})
            print(f"✅ Created topic '{TOPIC_NAME}'")

        # Create subscription if it doesn't exist
        try:
            subscriber.get_subscription(
                request={"subscription": subscription_path})
            print(f"✅ Subscription '{SUBSCRIPTION_NAME}' already exists")
        except Exception:
            subscription = subscriber.create_subscription(
                request={"name": subscription_path, "topic": topic_path}
            )
            print(f"✅ Created subscription '{SUBSCRIPTION_NAME}'")

        print("\n🎉 Pub/Sub setup completed successfully!")
        print(f"📤 Topic: {topic_path}")
        print(f"📥 Subscription: {subscription_path}")

        return True

    except Exception as e:
        print(f"❌ Error setting up Pub/Sub: {e}")
        return False


if __name__ == "__main__":
    print("🚀 Setting up Google Cloud Pub/Sub...")
    success = setup_pubsub()

    if success:
        print("\n✅ You can now run:")
        print("   python linksmongo.py")
        print("   python fourbrowsers_pubsub.py")
    else:
        print("\n❌ Setup failed. Please check your credentials and try again.")
