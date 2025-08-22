import time
import random
import string
import os
import json
import threading
from datetime import datetime
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError, Error as PlaywrightError
from PIL import Image, ImageEnhance
from typing import Dict, List, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import math
from google.cloud import pubsub_v1, storage
from google.oauth2 import service_account
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from captcha_solver import extract_text_from_image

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
    BASE_THORDATA_PROXY_USERNAME,
    THORDATA_PROXY_PASSWORD,
    THORDATA_PROXY_SERVER,
    BASE_SMART_PROXY_USERNAME,
    SMART_PROXY_PASSWORD,
    SMART_PROXY_SERVER,
    TARGET_URL,
    URLS_PER_IP,
    BASE_OUTPUT_FOLDER,
    GCS_BUCKET_NAME,
    GCS_BUCKET_LOCATION
)

# ===========================
# Error Types for Tracking
# ===========================


class ErrorTypes:
    TIMEOUT_ERROR = "TimeoutError"
    CAPTCHA_ERROR = "CaptchaError"
    NETWORK_ERROR = "NetworkError"
    PARSING_ERROR = "ParsingError"
    ELEMENT_NOT_FOUND = "ElementNotFoundError"
    UNKNOWN_ERROR = "UnknownError"


# ===========================
# Thread-safe Global Results List
# ===========================
SCRAPED_RECORDS = []
RESULTS_LOCK = threading.Lock()

# ===========================
# Progress Tracking and Metadata
# ===========================
PROCESSING_STATS = {
    'total_urls_processed': 0,
    'successful_screenshots': 0,
    'failed_screenshots': 0,
    'ip_rotations': 0,
    'start_time': None,
    'current_batch': 0,
    'current_ip_batch': 0
}
STATS_LOCK = threading.Lock()

# ===========================
# Logging Functions (Thread-safe)
# ===========================


def log_message(message, log_file="process_log.txt", browser_id=None):
    """Thread-safe enhanced logging function with timestamps and browser ID"""
    if browser_id is not None:
        formatted_message = f"[Browser-{browser_id}] {message}"
    else:
        formatted_message = message

    print(formatted_message)
    with open(log_file, "a", encoding="utf-8") as f:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        f.write(f"[{timestamp}] {formatted_message}\n")


def log_error(record_id: str, error_type: str, error_details: str, log_file: str, browser_id=None):
    """Thread-safe dedicated error logging function"""
    error_msg = f"❌ Record {record_id}: {error_type} - {error_details}"
    log_message(error_msg, log_file, browser_id)


def update_processing_stats(stat_type: str, value: int = 1):
    """Thread-safe function to update processing statistics"""
    with STATS_LOCK:
        if stat_type in PROCESSING_STATS:
            PROCESSING_STATS[stat_type] += value


def get_processing_stats():
    """Get current processing statistics"""
    with STATS_LOCK:
        return PROCESSING_STATS.copy()


def log_progress_summary(log_file: str, batch_id: str = None):
    """Log current progress summary"""
    stats = get_processing_stats()
    if stats['start_time']:
        elapsed_time = (datetime.now() - stats['start_time']).total_seconds()
        elapsed_minutes = elapsed_time / 60

        log_message(
            f"📊 PROGRESS SUMMARY - Batch: {batch_id or 'N/A'}", log_file)
        log_message(
            f"   ⏱️  Elapsed Time: {elapsed_minutes:.1f} minutes", log_file)
        log_message(
            f"   📈 Total URLs Processed: {stats['total_urls_processed']}", log_file)
        log_message(
            f"   ✅ Successful Screenshots: {stats['successful_screenshots']}", log_file)
        log_message(
            f"   ❌ Failed Screenshots: {stats['failed_screenshots']}", log_file)
        log_message(f"   🔄 IP Rotations: {stats['ip_rotations']}", log_file)
        log_message(f"   📦 Current Batch: {stats['current_batch']}", log_file)
        log_message(
            f"   🌐 Current IP Batch: {stats['current_ip_batch']}", log_file)

        if stats['total_urls_processed'] > 0:
            success_rate = (stats['successful_screenshots'] /
                            stats['total_urls_processed']) * 100
            log_message(f"   📊 Success Rate: {success_rate:.1f}%", log_file)

# ===========================
# Google Cloud Pub/Sub Setup
# ===========================


def setup_pubsub():
    """Setup Google Cloud Pub/Sub subscriber client"""
    try:
        # Set credentials
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GOOGLE_APPLICATION_CREDENTIALS

        # Initialize subscriber client
        subscriber = pubsub_v1.SubscriberClient()

        # Get subscription path
        subscription_path = subscriber.subscription_path(
            PROJECT_ID, SUBSCRIPTION_NAME)

        print(f"✅ Pub/Sub subscriber setup complete")
        print(f"📥 Subscription: {SUBSCRIPTION_NAME}")

        return subscriber, subscription_path

    except Exception as e:
        print(f"❌ Error setting up Pub/Sub: {e}")
        return None, None

# ===========================
# Google Cloud Storage Setup
# ===========================


def setup_gcs():
    """Setup Google Cloud Storage client and bucket"""
    try:
        # Set GCS credentials (different from Pub/Sub)
        gcs_credentials = "ken-cloud-436408-tsbridge-sa.json"
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = gcs_credentials

        # Initialize storage client
        storage_client = storage.Client()

        # Get or create bucket
        try:
            bucket = storage_client.get_bucket(GCS_BUCKET_NAME)
            print(f"✅ GCS bucket '{GCS_BUCKET_NAME}' already exists")
        except Exception:
            bucket = storage_client.create_bucket(
                GCS_BUCKET_NAME, location=GCS_BUCKET_LOCATION)
            print(
                f"✅ Created GCS bucket '{GCS_BUCKET_NAME}' in {GCS_BUCKET_LOCATION}")

        return storage_client, bucket

    except Exception as e:
        print(f"❌ Error setting up GCS: {e}")
        return None, None


def upload_screenshot_to_gcs(bucket, local_path: str, gcs_path: str) -> str:
    """Upload screenshot to Google Cloud Storage"""
    try:
        blob = bucket.blob(gcs_path)
        blob.upload_from_filename(local_path)

        # Get public URL
        gcs_url = f"https://storage.googleapis.com/{GCS_BUCKET_NAME}/{gcs_path}"
        print(f"   ☁️ Screenshot uploaded to GCS: {gcs_url}")
        return gcs_url

    except Exception as e:
        print(f"   ❌ Error uploading to GCS: {e}")
        return ""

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
# Proxy Username Rotation with IP Management
# ===========================


def generate_dynamic_proxy_username(base_username, browser_id, batch_id):
    """Generate dynamic proxy username for session rotation with browser ID and batch ID"""
    if '-country-' in base_username:
        parts = base_username.split('-country-', 1)
        customer_id_prefix = parts[0]
        country_and_rest_suffix = '-country-' + parts[1]
    else:
        customer_id_prefix = base_username
        country_and_rest_suffix = ""

    session_id = ''.join(random.choices(
        string.ascii_lowercase + string.digits, k=8))
    return f"{customer_id_prefix}-browser{browser_id}-batch{batch_id}-session-{session_id}{country_and_rest_suffix}"

# ===========================
# Image Preprocessing for Captcha
# ===========================


def preprocess_image(image_path, browser_id=None):
    """Preprocess captcha image for better OCR accuracy"""
    try:
        log_message(
            f"   - Preprocessing image: {image_path}", browser_id=browser_id)
        img = Image.open(image_path).convert('L')  # Convert to grayscale
        enhancer = ImageEnhance.Contrast(img)
        img = enhancer.enhance(2)  # Increase contrast
        img = img.point(lambda x: 0 if x < 140 else 255)  # Binarize image
        processed_path = image_path.replace(".png", "_processed.png")
        img.save(processed_path)
        return processed_path
    except Exception as e:
        log_message(
            f"   - ⚠️ Image processing failed: {e}", browser_id=browser_id)
        return image_path

# ===========================
# Solve Captcha
# ===========================


def solve_captcha_automatically(captcha_path, browser_id=None):
    """Solve CAPTCHA using OCR with preprocessing"""
    log_message("🤖 Solving CAPTCHA with Capsolver...", browser_id=browser_id)
    processed_path = preprocess_image(captcha_path, browser_id)
    solution = extract_text_from_image(processed_path)
    if solution:
        log_message(
            f"   ✅ Captcha solved: '{solution}'", browser_id=browser_id)
        return solution
    log_message("   ❌ Captcha OCR failed.", browser_id=browser_id)
    return None

# ===========================
# Enhanced Record Scraping with Screenshot
# ===========================


def scrape_record_with_screenshot(context, record: Dict, screenshot_folder: str, log_file: str, browser_id: int, gcs_bucket, batch_id: str, max_retries: int = 3) -> Dict:
    """
    Scrape individual record with screenshot capture and enhanced error handling
    Updates the record in-place with success/failure status
    """
    record_id = record.get('record_id', 'unknown')
    document_url = record.get('document_url', '')

    if not document_url:
        record.update({
            'status': 'failed',
            'error_kind': ErrorTypes.ELEMENT_NOT_FOUND,
            'error_details': 'No document URL found',
            'screenshot_status': 'skipped'
        })
        return record

    for attempt in range(1, max_retries + 1):
        page = None
        try:
            log_message(
                f"📸 Scraping {record_id} (Attempt {attempt}/{max_retries}): {document_url}", log_file, browser_id)

            page = context.new_page()
            page.set_default_timeout(60000)
            page.set_viewport_size({"width": 1920, "height": 1080})
            page.emulate_media(media="screen")

            # Navigate to document URL
            page.goto(document_url, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_load_state("load")
            time.sleep(8)  # Wait for dynamic content

            # Take screenshot of first page
            first_ss_path = os.path.join(
                screenshot_folder, f"browser{browser_id}_{record_id}_page1.png")
            page.screenshot(path=first_ss_path, full_page=True)

            # Upload to Google Cloud Storage
            gcs_path_page1 = f"screenshots/{batch_id}/{record_id}_page1.png"
            gcs_url_page1 = upload_screenshot_to_gcs(
                gcs_bucket, first_ss_path, gcs_path_page1)

            record['screenshot_page1'] = first_ss_path
            record['gcs_url_page1'] = gcs_url_page1
            log_message(
                f"   ✅ Page 1 screenshot saved: {first_ss_path}", log_file, browser_id)

            # Try to capture second page if available
            next_button = page.locator("text=Next")
            if next_button.is_visible():
                try:
                    next_button.click()
                    page.wait_for_load_state("load")
                    time.sleep(3)
                    second_ss_path = os.path.join(
                        screenshot_folder, f"browser{browser_id}_{record_id}_page2.png")
                    page.screenshot(path=second_ss_path, full_page=True)

                    # Upload to Google Cloud Storage
                    gcs_path_page2 = f"screenshots/{batch_id}/{record_id}_page2.png"
                    gcs_url_page2 = upload_screenshot_to_gcs(
                        gcs_bucket, second_ss_path, gcs_path_page2)

                    record['screenshot_page2'] = second_ss_path
                    record['gcs_url_page2'] = gcs_url_page2
                    log_message(
                        f"   ✅ Page 2 screenshot saved: {second_ss_path}", log_file, browser_id)
                except Exception as e:
                    log_message(
                        f"   ⚠️ Could not capture second page: {e}", log_file, browser_id)
                    record['screenshot_page2'] = 'failed'
            else:
                record['screenshot_page2'] = 'not_available'

            # Extract additional document details if available on the page
            try:
                document_details = extract_document_page_details(page)
                record.update(document_details)
            except Exception as e:
                log_message(
                    f"   ⚠️ Could not extract additional document details: {e}", log_file, browser_id)
                record['additional_details_error'] = str(e)

            # Mark as successful
            record.update({
                'status': 'success',
                'error_kind': '',
                'screenshot_status': 'completed',
                'scrape_timestamp': datetime.now().isoformat()
            })

            log_message(
                f"   ✅ Successfully scraped {record_id}", log_file, browser_id)
            return record

        except PlaywrightTimeoutError as e:
            error_type = ErrorTypes.TIMEOUT_ERROR
            error_details = f"Timeout on attempt {attempt}: {str(e)}"
            log_error(record_id, error_type,
                      error_details, log_file, browser_id)

            if attempt == max_retries:
                record.update({
                    'status': 'failed',
                    'error_kind': error_type,
                    'error_details': error_details,
                    'screenshot_status': 'failed_timeout'
                })
            else:
                time.sleep(7)  # Wait before retry

        except Exception as e:
            error_type = ErrorTypes.UNKNOWN_ERROR
            error_details = f"Error on attempt {attempt}: {str(e)}"
            log_error(record_id, error_type,
                      error_details, log_file, browser_id)

            if attempt == max_retries:
                record.update({
                    'status': 'failed',
                    'error_kind': error_type,
                    'error_details': error_details,
                    'screenshot_status': 'failed_error'
                })
            else:
                time.sleep(7)  # Wait before retry

        finally:
            if page:
                try:
                    page.close()
                except Exception:
                    pass

    return record

# ===========================
# Extract Additional Document Details
# ===========================


def extract_document_page_details(page) -> Dict:
    """
    Extract additional details from the document detail page
    """
    details = {}
    try:
        # Extract document-specific information
        if page.locator("h1, .document-title").count() > 0:
            details['document_title'] = page.locator(
                "h1, .document-title").first.inner_text().strip()

        if page.locator(".registration-office, .office-name").count() > 0:
            details['registration_office'] = page.locator(
                ".registration-office, .office-name").first.inner_text().strip()

        if page.locator(".stamp-duty, .duty-amount").count() > 0:
            details['stamp_duty'] = page.locator(
                ".stamp-duty, .duty-amount").first.inner_text().strip()

        # Extract table data if present
        if page.locator("table").count() > 0:
            table_data = []
            rows = page.locator("table tr").all()
            for row in rows[:10]:  # Limit to first 10 rows to avoid excessive data
                cells = row.locator("td").all()
                if len(cells) >= 2:
                    row_data = [cell.inner_text().strip()
                                for cell in cells[:5]]  # Limit columns
                    table_data.append(row_data)
            if table_data:
                details['additional_table_data'] = table_data

    except Exception as e:
        details['extraction_error'] = str(e)

    return details

# ===========================
# Process URLs from Pub/Sub with IP Rotation
# ===========================


def process_urls_from_pubsub(subscriber, subscription_path: str, output_folder: str, log_file: str, gcs_bucket):
    """Process URLs from Pub/Sub with proper IP rotation (5 URLs per IP)"""

    def callback(message):
        """Callback function to process Pub/Sub messages"""
        try:
            # Parse message data
            data = json.loads(message.data.decode("utf-8"))
            batch_id = data.get("batch_id", "unknown")
            urls = data.get("urls", [])
            batch_size = data.get("batch_size", 0)

            # Update processing stats
            update_processing_stats('current_batch', 1)

            print(f"\n📦 Processing batch: {batch_id} with {batch_size} URLs")
            print(f"🔄 IP will change after every {URLS_PER_IP} URLs")

            # Log progress at start of batch
            log_message(
                f"🚀 STARTING BATCH: {batch_id} with {batch_size} URLs", log_file)
            log_progress_summary(log_file, batch_id)

            # Process URLs with IP rotation
            process_url_batch_with_ip_rotation(
                urls, output_folder, log_file, batch_id, gcs_bucket)

            # Acknowledge message
            message.ack()
            print(f"✅ Batch {batch_id} processed and acknowledged")

            # Log progress after batch completion
            log_message(f"🎉 COMPLETED BATCH: {batch_id}", log_file)
            log_progress_summary(log_file, batch_id)

        except Exception as e:
            print(f"❌ Error processing message: {e}")
            # Nack message to retry
            message.nack()

    # Start listening for messages
    print(f"🎧 Starting Pub/Sub listener on subscription: {SUBSCRIPTION_NAME}")
    streaming_pull_future = subscriber.subscribe(
        subscription_path, callback=callback)

    try:
        # Keep the main thread alive
        streaming_pull_future.result()
    except KeyboardInterrupt:
        streaming_pull_future.cancel()
        print("\n🛑 Pub/Sub listener stopped by user")

# ===========================
# Process URL Batch with IP Rotation
# ===========================


def process_url_batch_with_ip_rotation(urls: List[Dict], output_folder: str, log_file: str, batch_id: str, gcs_bucket):
    """Process a batch of URLs with IP rotation (5 URLs per IP)"""

    if not urls:
        print("⚠️ No URLs in batch to process")
        return

    # Group URLs into IP rotation batches
    ip_batches = []
    for i in range(0, len(urls), URLS_PER_IP):
        ip_batch = urls[i:i + URLS_PER_IP]
        ip_batches.append(ip_batch)

    print(
        f"📊 Split {len(urls)} URLs into {len(ip_batches)} IP rotation batches")

    # Process each IP batch with a new browser context (new IP)
    for ip_batch_idx, ip_batch in enumerate(ip_batches, 1):
        # Update processing stats
        update_processing_stats('current_ip_batch', 1)
        update_processing_stats('ip_rotations', 1)

        print(
            f"\n🌐 Processing IP batch {ip_batch_idx}/{len(ip_batches)} ({len(ip_batch)} URLs)")
        print(f"🔄 New IP will be used for this batch")

        # Log IP batch progress
        log_message(
            f"🌐 STARTING IP BATCH: {ip_batch_idx}/{len(ip_batches)} with {len(ip_batch)} URLs", log_file)

        # Process this IP batch with a single browser context
        process_ip_batch(ip_batch, output_folder,
                         log_file, batch_id, ip_batch_idx, gcs_bucket)

        # Small delay between IP changes
        if ip_batch_idx < len(ip_batches):
            print(f"⏳ Waiting 3 seconds before changing IP...")
            time.sleep(3)

        # Log IP batch completion
        log_message(
            f"✅ COMPLETED IP BATCH: {ip_batch_idx}/{len(ip_batches)}", log_file)

# ===========================
# Process IP Batch (Same IP for all URLs in batch)
# ===========================


def process_ip_batch(urls: List[Dict], output_folder: str, log_file: str, batch_id: str, ip_batch_idx: int, gcs_bucket):
    """Process URLs in a single IP batch (same IP for all URLs)"""

    with sync_playwright() as p:
        browser = None
        try:
            # Generate unique proxy username for this IP batch
            dynamic_username = generate_dynamic_proxy_username(
                BASE_THORDATA_PROXY_USERNAME,
                f"batch{ip_batch_idx}",
                batch_id
            )

            # Configure proxy for this IP batch
            proxy_config = {
                "server": SMART_PROXY_SERVER,
                "username": BASE_SMART_PROXY_USERNAME,
                "password": SMART_PROXY_PASSWORD
            }

            print(f"🔌 Using proxy with username: {dynamic_username}")

            # Launch browser with this IP
            browser = p.chromium.launch(
                headless=False,
                slow_mo=300,
                proxy=proxy_config
            )
            context = browser.new_context(
                ignore_https_errors=True, accept_downloads=True)

            print(f"✅ Browser launched for IP batch {ip_batch_idx}")

            # Process each URL in this IP batch
            for url_idx, url_data in enumerate(urls, 1):
                try:
                    # Create record structure
                    record = {
                        'record_id': f"{batch_id}_ip{ip_batch_idx}_url{url_idx}",
                        'document_url': url_data.get('document_url', url_data.get('url', '')),
                        'year': url_data.get('year', ''),
                        'document_type': url_data.get('document_type', ''),
                        'village': url_data.get('village', ''),
                        'taluka': url_data.get('taluka', ''),
                        'batch_id': batch_id,
                        'ip_batch_idx': ip_batch_idx,
                        'url_idx': url_idx,
                        'timestamp': datetime.now().isoformat()
                    }

                    print(
                        f"   📸 Processing URL {url_idx}/{len(urls)}: {record['document_url'][:100]}...")

                    # Scrape record with screenshots
                    screenshot_folder = os.path.join(
                        output_folder, "screenshots", batch_id)
                    os.makedirs(screenshot_folder, exist_ok=True)

                    updated_record = scrape_record_with_screenshot(
                        context, record, screenshot_folder, log_file, f"batch{ip_batch_idx}", gcs_bucket, batch_id
                    )

                    # Update processing stats
                    update_processing_stats('total_urls_processed', 1)
                    if updated_record.get('status') == 'success':
                        update_processing_stats('successful_screenshots', 1)
                    else:
                        update_processing_stats('failed_screenshots', 1)

                    # Save individual record result
                    save_record_result(updated_record, output_folder, batch_id)

                    # Update MongoDB status
                    update_mongodb_record_status(url_data, updated_record)

                    print(f"   ✅ URL {url_idx} processed successfully")

                    # Log progress every 5 URLs
                    if url_idx % 5 == 0:
                        log_progress_summary(log_file, batch_id)

                    # Small delay between URLs in same IP batch
                    if url_idx < len(urls):
                        time.sleep(2)

                except Exception as e:
                    print(f"   ❌ Error processing URL {url_idx}: {e}")
                    # Continue with next URL
                    continue

            print(f"🎉 IP batch {ip_batch_idx} completed successfully")

        except Exception as e:
            print(f"❌ Error in IP batch {ip_batch_idx}: {e}")
        finally:
            if browser:
                try:
                    browser.close()
                    print(f"🔒 Browser for IP batch {ip_batch_idx} closed")
                except Exception:
                    pass

# ===========================
# Save Record Result
# ===========================


def save_record_result(record: Dict, output_folder: str, batch_id: str):
    """Save individual record result to JSON file"""
    try:
        results_folder = os.path.join(output_folder, "results", batch_id)
        os.makedirs(results_folder, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"record_{record['record_id']}_{timestamp}.json"
        filepath = os.path.join(results_folder, filename)

        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(record, f, ensure_ascii=False, indent=2)

        print(f"   💾 Record result saved: {filepath}")

    except Exception as e:
        print(f"   ❌ Error saving record result: {e}")


def save_metadata_file(output_folder: str, log_file: str):
    """Save comprehensive metadata about the processing session"""
    try:
        metadata_folder = os.path.join(output_folder, "metadata")
        os.makedirs(metadata_folder, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        metadata_filename = f"processing_metadata_{timestamp}.json"
        metadata_path = os.path.join(metadata_folder, metadata_filename)

        stats = get_processing_stats()

        metadata = {
            'session_info': {
                'start_time': stats['start_time'].isoformat() if stats['start_time'] else None,
                'end_time': datetime.now().isoformat(),
                'session_duration_minutes': None
            },
            'processing_stats': {
                'total_urls_processed': stats['total_urls_processed'],
                'successful_screenshots': stats['successful_screenshots'],
                'failed_screenshots': stats['failed_screenshots'],
                'ip_rotations': stats['ip_rotations'],
                'current_batch': stats['current_batch'],
                'current_ip_batch': stats['current_ip_batch']
            },
            'system_config': {
                'urls_per_ip': URLS_PER_IP,
                'base_output_folder': BASE_OUTPUT_FOLDER,
                'gcs_bucket': GCS_BUCKET_NAME,
                'gcs_location': GCS_BUCKET_LOCATION,
                'pubsub_topic': TOPIC_NAME,
                'pubsub_subscription': SUBSCRIPTION_NAME
            },
            'performance_metrics': {
                'success_rate': None,
                'average_processing_time_per_url': None,
                'ip_rotation_frequency': None
            }
        }

        # Calculate performance metrics
        if stats['total_urls_processed'] > 0:
            metadata['performance_metrics'][
                'success_rate'] = f"{(stats['successful_screenshots'] / stats['total_urls_processed']) * 100:.1f}%"

        if stats['start_time'] and stats['total_urls_processed'] > 0:
            session_duration = (
                datetime.now() - stats['start_time']).total_seconds() / 60
            metadata['session_info']['session_duration_minutes'] = round(
                session_duration, 2)

            if session_duration > 0:
                avg_time_per_url = session_duration / \
                    stats['total_urls_processed']
                metadata['performance_metrics'][
                    'average_processing_time_per_url'] = f"{avg_time_per_url:.2f} minutes"

        if stats['total_urls_processed'] > 0:
            ip_rotation_freq = stats['ip_rotations'] / \
                stats['total_urls_processed']
            metadata['performance_metrics'][
                'ip_rotation_frequency'] = f"{ip_rotation_freq:.2f} rotations per URL"

        # Save metadata
        with open(metadata_path, 'w', encoding='utf-8') as f:
            json.dump(metadata, f, ensure_ascii=False, indent=2)

        log_message(f"💾 Metadata saved to: {metadata_path}", log_file)
        return metadata_path

    except Exception as e:
        log_message(f"❌ Error saving metadata: {e}", log_file)
        return None

# ===========================
# Update MongoDB Record Status
# ===========================


def update_mongodb_record_status(original_url: Dict, processed_record: Dict):
    """Update MongoDB with processing results"""
    try:
        collection = connect_to_mongodb()
        if collection is None:
            return

        # Find and update the original document
        query = {"_id": original_url.get("_id")}
        update_data = {
            "$set": {
                "status": "screenshot-completed" if processed_record.get('status') == 'success' else "screenshot-failed",
                "screenshot_status": processed_record.get('screenshot_status', 'unknown'),
                "processed_at": datetime.now(),
                "processing_result": processed_record,
                "gcs_urls": {
                    "page1": processed_record.get('gcs_url_page1', ''),
                    "page2": processed_record.get('gcs_url_page2', '')
                }
            }
        }

        result = collection.update_one(query, update_data)
        if result.modified_count > 0:
            print(
                f"   💾 MongoDB updated for record: {processed_record.get('record_id')}")

    except Exception as e:
        print(f"   ❌ Error updating MongoDB: {e}")

# ===========================
# Main Function
# ===========================


def main():
    """Main function to consume URLs from Pub/Sub and process with IP rotation"""
    print("🚀 Starting IGR Screenshot Processor with Pub/Sub and IP Rotation")
    print("=" * 70)

    # Initialize processing stats
    with STATS_LOCK:
        PROCESSING_STATS['start_time'] = datetime.now()
        PROCESSING_STATS['total_urls_processed'] = 0
        PROCESSING_STATS['successful_screenshots'] = 0
        PROCESSING_STATS['failed_screenshots'] = 0
        PROCESSING_STATS['ip_rotations'] = 0
        PROCESSING_STATS['current_batch'] = 0
        PROCESSING_STATS['current_ip_batch'] = 0

    # Setup output folder
    output_folder = BASE_OUTPUT_FOLDER
    os.makedirs(output_folder, exist_ok=True)

    # Setup log file
    log_file = os.path.join(output_folder, "process_log.txt")

    # Setup Pub/Sub
    subscriber, subscription_path = setup_pubsub()
    if subscriber is None:
        print("❌ Failed to setup Pub/Sub. Exiting...")
        return

    # Setup Google Cloud Storage
    storage_client, gcs_bucket = setup_gcs()
    if gcs_bucket is None:
        print("❌ Failed to setup GCS. Exiting...")
        return

    # Connect to MongoDB
    mongo_collection = connect_to_mongodb()
    if mongo_collection is None:
        print("❌ Failed to connect to MongoDB. Exiting...")
        return

    print(f"\n📁 Output folder: {output_folder}")
    print(f"📝 Log file: {log_file}")
    print(f"🔄 IP rotation: Every {URLS_PER_IP} URLs")
    print(f"📤 Pub/Sub topic: {TOPIC_NAME}")
    print(f"📥 Pub/Sub subscription: {SUBSCRIPTION_NAME}")
    print(f"☁️ GCS bucket: {GCS_BUCKET_NAME}")
    print(f"📍 GCS location: {GCS_BUCKET_LOCATION}")

    # Log initial progress
    log_message("🚀 SYSTEM STARTED - Waiting for Pub/Sub messages...", log_file)
    log_progress_summary(log_file, "INITIAL")

    # Start processing URLs from Pub/Sub
    try:
        process_urls_from_pubsub(
            subscriber, subscription_path, output_folder, log_file, gcs_bucket)
    except KeyboardInterrupt:
        print("\n🛑 Process stopped by user")
        log_message("🛑 PROCESS STOPPED BY USER", log_file)
        log_progress_summary(log_file, "FINAL")
    except Exception as e:
        print(f"❌ Error in main process: {e}")
        log_message(f"❌ CRITICAL ERROR IN MAIN PROCESS: {e}", log_file)
        log_progress_summary(log_file, "ERROR")
    finally:
        # Log final statistics
        final_stats = get_processing_stats()
        log_message("🎉 IGR Screenshot Processor completed!", log_file)
        log_message("📊 FINAL STATISTICS:", log_file)
        log_message(
            f"   📈 Total URLs Processed: {final_stats['total_urls_processed']}", log_file)
        log_message(
            f"   ✅ Successful Screenshots: {final_stats['successful_screenshots']}", log_file)
        log_message(
            f"   ❌ Failed Screenshots: {final_stats['failed_screenshots']}", log_file)
        log_message(
            f"   🔄 Total IP Rotations: {final_stats['ip_rotations']}", log_file)

        if final_stats['total_urls_processed'] > 0:
            final_success_rate = (
                final_stats['successful_screenshots'] / final_stats['total_urls_processed']) * 100
            log_message(
                f"   📊 Final Success Rate: {final_success_rate:.1f}%", log_file)

        # Save comprehensive metadata
        metadata_path = save_metadata_file(output_folder, log_file)
        if metadata_path:
            log_message(
                f"📋 Complete metadata saved to: {metadata_path}", log_file)

        print("\n🎉 IGR Screenshot Processor completed!")


# ===========================
# Run Script
# ===========================
if __name__ == "__main__":
    main()
