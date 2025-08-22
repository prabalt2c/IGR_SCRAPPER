#!/usr/bin/env python3
"""
Configuration file for IGR Pub/Sub Screenshot System
"""

import os
from typing import Dict, Any

# ===========================
# Google Cloud Configuration
# ===========================
GOOGLE_APPLICATION_CREDENTIALS = "realm-cloud-465308-3a987e6daba3.json"
PROJECT_ID = "realm-cloud-465308"
TOPIC_NAME = "igr-urls-topic"
SUBSCRIPTION_NAME = "igr-urls-subscription"

# ===========================
# Google Cloud Storage Configuration
# ===========================
GCS_BUCKET_NAME = "igr-screenshots"
# You can change this to your preferred region
GCS_BUCKET_LOCATION = "us-central1"

# ===========================
# Google Cloud Storage Configuration
# ===========================
GCS_BUCKET_NAME = "igr-screenshots"
# You can change this to your preferred region
GCS_BUCKET_LOCATION = "us-central1"

# ===========================
# MongoDB Configuration
# ===========================
MONGO_URI = "mongodb+srv://varshinir:6xTu4HjqF010zk3D@realm.bkeia.mongodb.net/test?retryWrites=true&w=majority"
MONGO_DB = "test"
MONGO_COLLECTION = "urls3"

# ===========================
# Proxy Configuration
# ===========================
BASE_THORDATA_PROXY_USERNAME = "td-customer-hdXMhtuot8ni-country-in-state-maharashtra"
THORDATA_PROXY_PASSWORD = "iyHxHphyuy3i"
THORDATA_PROXY_SERVER = "42q6t9rp.as.thordata.net:9999"

BASE_SMART_PROXY_USERNAME = "verificationuser"
SMART_PROXY_PASSWORD = "dJfA1cdMOpb60v5rau"
SMART_PROXY_SERVER = "gate.decodo.com:7000"

# ===========================
# IGR Website Configuration
# ===========================
TARGET_URL = "https://pay2igr.igrmaharashtra.gov.in/eDisplay/Propertydetails/index"

# ===========================
# Processing Configuration
# ===========================
URLS_PER_IP = 5  # Number of URLs to process with same IP before changing
MAX_URLS_PER_BATCH = 100  # Maximum URLs to publish in one run
BATCH_SIZE = 5  # Number of URLs per batch for IP rotation

# ===========================
# Output Configuration
# ===========================
BASE_OUTPUT_FOLDER = "four_scraped_property_records_pubsub"
SCREENSHOT_FOLDER = "screenshots"
RESULTS_FOLDER = "results"
LOG_FILE = "process_log.txt"

# ===========================
# Browser Configuration
# ===========================
BROWSER_HEADLESS = False
BROWSER_SLOW_MO = 300
BROWSER_TIMEOUT = 60000
PAGE_LOAD_TIMEOUT = 8000

# ===========================
# Retry Configuration
# ===========================
MAX_RETRIES = 3
RETRY_DELAY = 7  # seconds
IP_CHANGE_DELAY = 3  # seconds between IP changes

# ===========================
# Logging Configuration
# ===========================
LOG_LEVEL = "INFO"
LOG_FORMAT = "[{timestamp}] [{browser_id}] {message}"

# ===========================
# Configuration Validation
# ===========================


def validate_config() -> Dict[str, Any]:
    """Validate configuration and return any issues"""
    issues = []

    # Check Google Cloud credentials
    if not os.path.exists(GOOGLE_APPLICATION_CREDENTIALS):
        issues.append(
            f"Google Cloud credentials file not found: {GOOGLE_APPLICATION_CREDENTIALS}")

    # Check required environment variables
    required_vars = [
        "PROJECT_ID",
        "TOPIC_NAME",
        "SUBSCRIPTION_NAME",
        "MONGO_URI",
        "MONGO_DB",
        "MONGO_COLLECTION"
    ]

    for var in required_vars:
        if not globals().get(var):
            issues.append(f"Required configuration missing: {var}")

    # Check proxy configuration
    proxy_vars = [
        "BASE_SMART_PROXY_USERNAME",
        "SMART_PROXY_PASSWORD",
        "SMART_PROXY_SERVER"
    ]

    for var in proxy_vars:
        if not globals().get(var):
            issues.append(f"Proxy configuration missing: {var}")

    return {
        "valid": len(issues) == 0,
        "issues": issues
    }

# ===========================
# Configuration Summary
# ===========================


def print_config_summary():
    """Print a summary of the current configuration"""
    print("🔧 IGR Pub/Sub System Configuration")
    print("=" * 50)

    print(f"📋 Google Cloud Project: {PROJECT_ID}")
    print(f"📤 Pub/Sub Topic: {TOPIC_NAME}")
    print(f"📥 Pub/Sub Subscription: {SUBSCRIPTION_NAME}")
    print(f"🗄️ MongoDB Collection: {MONGO_COLLECTION}")
    print(f"🔄 IP Rotation: Every {URLS_PER_IP} URLs")
    print(f"📦 Batch Size: {BATCH_SIZE} URLs per batch")
    print(f"📁 Output Folder: {BASE_OUTPUT_FOLDER}")
    print(f"🔌 Proxy Server: {SMART_PROXY_SERVER}")

    # Validate configuration
    validation = validate_config()
    if validation["valid"]:
        print("\n✅ Configuration is valid")
    else:
        print("\n❌ Configuration issues found:")
        for issue in validation["issues"]:
            print(f"   - {issue}")

# ===========================
# Environment Override
# ===========================


def load_env_overrides():
    """Load configuration overrides from environment variables"""
    env_mapping = {
        "GOOGLE_APPLICATION_CREDENTIALS": "GOOGLE_APPLICATION_CREDENTIALS",
        "PROJECT_ID": "PROJECT_ID",
        "TOPIC_NAME": "TOPIC_NAME",
        "SUBSCRIPTION_NAME": "SUBSCRIPTION_NAME",
        "MONGO_URI": "MONGO_URI",
        "MONGO_DB": "MONGO_DB",
        "MONGO_COLLECTION": "MONGO_COLLECTION",
        "URLS_PER_IP": "URLS_PER_IP",
        "BATCH_SIZE": "BATCH_SIZE",
        "MAX_URLS_PER_BATCH": "MAX_URLS_PER_BATCH"
    }

    for env_var, config_var in env_mapping.items():
        env_value = os.getenv(env_var)
        if env_value:
            # Convert numeric values
            if config_var in ["URLS_PER_IP", "BATCH_SIZE", "MAX_URLS_PER_BATCH"]:
                try:
                    globals()[config_var] = int(env_value)
                except ValueError:
                    print(
                        f"⚠️ Invalid numeric value for {env_var}: {env_value}")
            else:
                globals()[config_var] = env_value
            print(f"🔧 Override: {config_var} = {env_value}")


# Load environment overrides when module is imported
load_env_overrides()

if __name__ == "__main__":
    print_config_summary()
