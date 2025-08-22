import time
import random
import string
import os
import json
import requests
from datetime import datetime
from typing import List, Dict
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError, Error as PlaywrightError
from PIL import Image, ImageEnhance
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from google.cloud import pubsub_v1
from google.oauth2 import service_account

from captcha_solver import extract_text_from_image

# ===========================
# MongoDB Configuration
# ===========================
MONGO_URI = "mongodb+srv://varshinir:6xTu4HjqF010zk3D@realm.bkeia.mongodb.net/test?retryWrites=true&w=majority"
MONGO_DB = "test"
MONGO_COLLECTION = "urls3"

# ===========================
# Google Cloud Pub/Sub Configuration
# ===========================
GOOGLE_APPLICATION_CREDENTIALS = "realm-cloud-465308-3a987e6daba3.json"
PROJECT_ID = "realm-cloud-465308"
TOPIC_NAME = "igr-urls-topic"
SUBSCRIPTION_NAME = "igr-urls-subscription"

# ===========================
# Proxy credentials
# ===========================
BASE_THORDATA_PROXY_USERNAME = "td-customer-hdXMhtuot8ni-country-in-state-maharashtra"
THORDATA_PROXY_PASSWORD = "iyHxHphyuy3i"
THORDATA_PROXY_SERVER = "42q6t9rp.as.thordata.net:9999"

BASE_SMART_PROXY_USERNAME = "verificationuser"
SMART_PROXY_PASSWORD = "dJfA1cdMOpb60v5rau"
SMART_PROXY_SERVER = "gate.decodo.com:7000"

TARGET_URL = "https://pay2igr.igrmaharashtra.gov.in/eDisplay/Propertydetails/index"

# ===========================
# Google Cloud Pub/Sub Setup
# ===========================


def setup_pubsub():
    """Setup Google Cloud Pub/Sub client and topic"""
    try:
        # Set credentials
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = GOOGLE_APPLICATION_CREDENTIALS

        # Initialize publisher client
        publisher = pubsub_v1.PublisherClient()

        # Get topic path
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

        # Create topic if it doesn't exist
        try:
            publisher.get_topic(request={"topic": topic_path})
            print(f"✅ Topic {TOPIC_NAME} already exists")
        except Exception:
            publisher.create_topic(request={"name": topic_path})
            print(f"✅ Created topic {TOPIC_NAME}")

        return publisher, topic_path

    except Exception as e:
        print(f"❌ Error setting up Pub/Sub: {e}")
        return None, None

# ===========================
# MongoDB Connection
# ===========================


def connect_to_mongodb():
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
# Convert MongoDB Documents to JSON-Serializable Format
# ===========================


def convert_url_to_serializable(url: str, year: str, document_type: str, village: str, taluka: str) -> Dict:
    """Convert URL data to JSON-serializable format for Pub/Sub"""
    return {
        "url": url,
        "document_url": url,
        "year": year,
        "document_type": document_type,
        "village": village,
        "taluka": taluka,
        "timestamp": datetime.now().isoformat(),
        "status": "urls-fetched",
        "pubsub_ready": True,
        "batch_processed": False
    }

# ===========================
# Publish URLs to Pub/Sub
# ===========================


def publish_urls_to_pubsub(publisher, topic_path: str, urls: List[str], year: str, document_type: str, village: str, taluka: str, batch_size: int = 5):
    """Publish URLs directly to Pub/Sub in batches for IP rotation"""
    try:
        total_published = 0

        # Group URLs into batches for IP rotation
        for i in range(0, len(urls), batch_size):
            batch = urls[i:i + batch_size]
            batch_id = f"batch_{i//batch_size + 1}"

            print(
                f"   📦 Publishing batch {batch_id} ({len(batch)} URLs) to Pub/Sub")

            # Convert URLs to serializable format
            serializable_batch = []
            for url in batch:
                serializable_url = convert_url_to_serializable(
                    url, year, document_type, village, taluka)
                serializable_batch.append(serializable_url)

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
            total_published += len(batch)

            # Small delay between batches
            time.sleep(0.5)

        print(
            f"   🎉 Successfully published {total_published} URLs to Pub/Sub in {(len(urls) + batch_size - 1) // batch_size} batches")
        return total_published

    except Exception as e:
        print(f"   ❌ Error publishing to Pub/Sub: {e}")
        return 0

# ===========================
# Save Links to MongoDB
# ===========================


def save_links_to_mongodb(links_data, year, document_type, village, taluka, collection):
    if collection is None:
        print("❌ No MongoDB connection available")
        return False

    try:
        documents_to_insert = []
        for url in links_data:
            document = {
                "url": url,
                "document_url": url,  # Add document_url field for Pub/Sub compatibility
                "year": year,
                "document_type": document_type,
                "village": village,
                "taluka": taluka,
                "timestamp": datetime.now(),
                "status": "urls-fetched",
                "pubsub_ready": True,  # Mark as ready for Pub/Sub
                "batch_processed": False  # Track if processed in batches
            }
            documents_to_insert.append(document)

        if documents_to_insert:
            result = collection.insert_many(documents_to_insert)
            print(
                f"   💾 Saved {len(result.inserted_ids)} documents to MongoDB")
            print(f"   📤 URLs are ready for Pub/Sub distribution")
            return True
        else:
            print("   ⚠️ No documents to save to MongoDB")
            return False
    except PyMongoError as e:
        print(f"   ❌ Error saving to MongoDB: {e}")
        return False

# ===========================
# Proxy Username Rotation
# ===========================


def generate_dynamic_proxy_username(base_username):
    if '-country-' in base_username:
        parts = base_username.split('-country-', 1)
        customer_id_prefix = parts[0]
        country_and_rest_suffix = '-country-' + parts[1]
    else:
        customer_id_prefix = base_username
        country_and_rest_suffix = ""
    session_id = ''.join(random.choices(
        string.ascii_lowercase + string.digits, k=8))
    return f"{customer_id_prefix}-session-{session_id}{country_and_rest_suffix}"


def test_proxy_connectivity(proxy_config):
    """Test if proxy is working before launching browser"""
    try:
        import requests
        test_url = "http://httpbin.org/ip"
        proxies = {
            'http': f"http://{proxy_config['username']}:{proxy_config['password']}@{proxy_config['server']}",
            'https': f"http://{proxy_config['username']}:{proxy_config['password']}@{proxy_config['server']}"
        }

        response = requests.get(test_url, proxies=proxies, timeout=10)
        if response.status_code == 200:
            print(
                f"   ✅ Proxy test successful: {response.json().get('origin', 'Unknown IP')}")
            return True
        else:
            print(
                f"   ❌ Proxy test failed with status: {response.status_code}")
            return False
    except Exception as e:
        print(f"   ❌ Proxy test error: {str(e)}")
        return False

# ===========================
# Image Preprocessing for Captcha
# ===========================


def preprocess_image(image_path):
    try:
        print(f"   - Preprocessing image: {image_path}")
        img = Image.open(image_path).convert('L')  # grayscale
        enhancer = ImageEnhance.Contrast(img)
        img = enhancer.enhance(2)  # increase contrast
        img = img.point(lambda x: 0 if x < 140 else 255)  # binarize
        processed_path = image_path.replace(".png", "_processed.png")
        img.save(processed_path)
        return processed_path
    except Exception as e:
        print(f"   - ⚠️ Image processing failed: {e}")
        return image_path


def validate_captcha_image(image_path):
    """Validate that the CAPTCHA image is readable and not corrupted"""
    try:
        img = Image.open(image_path)
        width, height = img.size

        # Check image dimensions
        if width < 50 or height < 20:
            print(f"   ⚠️ CAPTCHA image too small: {width}x{height}")
            return False

        # Check if image has content (not completely blank)
        img_array = img.convert('L')
        pixels = list(img_array.getdata())
        non_white_pixels = [p for p in pixels if p < 250]

        if len(non_white_pixels) < 100:  # Too few dark pixels
            print(
                f"   ⚠️ CAPTCHA image appears too blank (only {len(non_white_pixels)} dark pixels)")
            return False

        print(
            f"   ✅ CAPTCHA image validation passed: {width}x{height}, {len(non_white_pixels)} dark pixels")
        return True

    except Exception as e:
        print(f"   ❌ CAPTCHA image validation failed: {e}")
        return False


def get_manual_captcha_input(captcha_path):
    """Get manual CAPTCHA input from user as last resort"""
    try:
        print(f"   🖐️  Manual CAPTCHA input required!")
        print(f"   📁 CAPTCHA image saved at: {captcha_path}")
        print("   👀 Please look at the image and enter the CAPTCHA text:")

        # Try to open the image for user to see
        try:
            from PIL import Image
            img = Image.open(captcha_path)
            img.show()  # This will open the image in default viewer
        except Exception as show_error:
            print(f"   ⚠️ Could not display image: {show_error}")

        manual_input = input("   📝 Enter CAPTCHA text: ").strip()

        if manual_input and len(manual_input) > 0:
            print(f"   ✅ Manual CAPTCHA input received: '{manual_input}'")
            return manual_input
        else:
            print("   ❌ No manual input received")
            return None

    except Exception as e:
        print(f"   ❌ Manual input error: {e}")
        return None

# ===========================
# Solve Captcha
# ===========================


def solve_captcha_automatically(captcha_path):
    """Solve CAPTCHA using OCR with preprocessing"""
    print("🤖 Solving CAPTCHA with Capsolver...")
    processed_path = preprocess_image(captcha_path)
    solution = extract_text_from_image(processed_path)

    # Check if solution is valid and handle error objects
    if solution:
        if isinstance(solution, dict) and 'error' in solution:
            print(f"   ❌ CAPTCHA solver error: {solution['error']}")
            return None
        elif isinstance(solution, str) and len(solution.strip()) > 0:
            print(f"   ✅ Captcha solved: '{solution}'")
            return solution
        else:
            print("   ❌ CAPTCHA solver returned invalid result")
            return None

    print("   ❌ Captcha OCR failed.")
    return None

# ===========================
# Save Links
# ===========================


def save_links_to_json(links_data, output_folder, year, village):
    os.makedirs(output_folder, exist_ok=True)
    filename = f"document_links_{village}_{year}.json"
    filepath = os.path.join(output_folder, filename)
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(links_data, f, ensure_ascii=False, indent=2)
    print(f"   💾 Saved {len(links_data)} document links to: {filepath}")
    return filepath

# ===========================
# Main Function
# ===========================


def test_login_page(year, district, taluka, village, article_type, output_folder, mongo_collection, publisher=None, topic_path=None):
    """Main function to extract links"""
    dynamic_username = generate_dynamic_proxy_username(
        BASE_THORDATA_PROXY_USERNAME)

    with sync_playwright() as p:
        browser = None
        context = None
        page = None
        try:
            # Proxy
            proxy_config = {
                "server": SMART_PROXY_SERVER,
                "username": BASE_SMART_PROXY_USERNAME,
                "password": SMART_PROXY_PASSWORD
            }

            os.makedirs(output_folder, exist_ok=True)

            # Test proxy connectivity first
            print("   🔌 Testing proxy connectivity...")
            if not test_proxy_connectivity(proxy_config):
                print("   ❌ Proxy test failed, but continuing anyway...")

            # Launch browser with better error handling
            try:
                browser = p.chromium.launch(
                    headless=False,
                    slow_mo=500,
                    proxy=proxy_config,
                    args=[
                        '--no-sandbox',
                        '--disable-dev-shm-usage',
                        '--disable-web-security',
                        '--disable-features=VizDisplayCompositor'
                    ]
                )
                context = browser.new_context(
                    ignore_https_errors=True,
                    accept_downloads=True,
                    viewport={'width': 1920, 'height': 1080}
                )
                page = context.new_page()
                page.set_default_timeout(90000)

                print("   🌐 Browser launched successfully")

            except Exception as browser_error:
                print(f"   ❌ Browser launch failed: {browser_error}")
                return False

            # Navigate to target URL with retry logic
            max_navigation_attempts = 3
            for nav_attempt in range(max_navigation_attempts):
                try:
                    print(
                        f"   🌐 Navigation attempt {nav_attempt + 1}/{max_navigation_attempts}")
                    page.goto(
                        TARGET_URL, wait_until="domcontentloaded", timeout=90000)
                    print("   ✅ Navigation successful")
                    break
                except Exception as nav_error:
                    print(
                        f"   ⚠️ Navigation attempt {nav_attempt + 1} failed: {nav_error}")
                    if nav_attempt == max_navigation_attempts - 1:
                        print("   ❌ All navigation attempts failed")
                        return False
                    time.sleep(5)  # Wait before retry

            # Captcha
            captcha_img_locator = page.locator("#captcha-img")
            captcha_path = os.path.join('captcha_new.png')
            error_message_locator = page.locator(
                ".message.error:has-text('Invalid CAPTCHA code. Please match exact case.')")

            attempt_count = 0
            max_captcha_attempts = 10  # Limit CAPTCHA attempts

            while attempt_count < max_captcha_attempts:
                attempt_count += 1
                print(
                    f"\n--- Attempt {attempt_count}/{max_captcha_attempts} solving CAPTCHA ---")

                try:
                    # Wait for CAPTCHA image with timeout
                    captcha_img_locator.wait_for(
                        state="visible", timeout=30000)
                    captcha_img_locator.screenshot(path=captcha_path)
                    print("   📸 CAPTCHA image captured")

                    # Validate the captured CAPTCHA image
                    if not validate_captcha_image(captcha_path):
                        print("   ⚠️ CAPTCHA image validation failed, retrying...")
                        if attempt_count < max_captcha_attempts:
                            time.sleep(3)
                            continue
                        else:
                            print("   ❌ Max CAPTCHA attempts reached")
                            return False

                except PlaywrightTimeoutError:
                    print("   ❌ CAPTCHA image timeout. Retrying...")
                    if attempt_count < max_captcha_attempts:
                        time.sleep(3)
                        continue
                    else:
                        print("   ❌ Max CAPTCHA attempts reached")
                        return False
                except Exception as captcha_error:
                    print(f"   ❌ CAPTCHA capture error: {captcha_error}")
                    if attempt_count < max_captcha_attempts:
                        time.sleep(3)
                        continue
                    else:
                        return False

                # Solve CAPTCHA
                captcha_text = solve_captcha_automatically(captcha_path)

                # Check if CAPTCHA solving returned an error object
                if isinstance(captcha_text, dict) and 'error' in captcha_text:
                    print(
                        f"   ❌ CAPTCHA solver error: {captcha_text['error']}")
                    print("   🔄 Retrying with new CAPTCHA...")
                    if attempt_count < max_captcha_attempts:
                        time.sleep(3)
                        continue
                    else:
                        print("   ❌ Max CAPTCHA attempts reached")
                        return False

                if not captcha_text or not isinstance(captcha_text, str):
                    print("   ⚠️ CAPTCHA solving failed, retrying...")
                    if attempt_count < max_captcha_attempts:
                        time.sleep(3)
                        continue
                    else:
                        print("   ❌ Max CAPTCHA attempts reached")
                        return False

                try:
                    # Fill form and submit
                    print("   📝 Filling form...")
                    page.locator(
                        "//input[@id='cpatchaTextBox']").fill(captcha_text)
                    page.select_option("#dbselect", year)
                    page.select_option("#district_id", district)
                    page.select_option("#taluka_id", taluka)
                    page.select_option("#village_id", village)
                    page.select_option("#article_id", article_type)
                    page.locator("//input[@id='free_text']").fill(year)

                    print("   🚀 Submitting form...")
                    page.locator("//button[@id='submit']").click()
                    time.sleep(5)

                    # Check for error message
                    if error_message_locator.is_visible():
                        print("   ⚠️ Invalid CAPTCHA. Retrying...")
                        page.reload()
                        time.sleep(3)
                    else:
                        print("   ✅ CAPTCHA solved successfully!")
                        break

                except Exception as form_error:
                    print(f"   ❌ Form submission error: {form_error}")
                    if attempt_count < max_captcha_attempts:
                        time.sleep(3)
                        continue
                    else:
                        return False

            if attempt_count >= max_captcha_attempts:
                print("   ❌ Failed to solve CAPTCHA after maximum attempts")
                return False

            # Extract Links
            try:
                print("   🔍 Configuring results display...")
                page.select_option("//select[@class='dt-input']", "All")

                print("   ⏳ Waiting for page to load...")
                page.wait_for_load_state('networkidle', timeout=30000)

                print("   📋 Waiting for results table...")
                page.locator("#tableparty").wait_for(
                    state="visible", timeout=30000)

                print("   🔗 Extracting download links...")
                download_links = page.locator(
                    "#tableparty a.btn.btn-info").all()

                if not download_links:
                    print("   ❌ No download links found.")
                    return False
                else:
                    print(f"   ✅ Found {len(download_links)} download links.")
                    links_data = []

                    for i, link_locator in enumerate(download_links):
                        try:
                            relative_url = link_locator.get_attribute('href')
                            if relative_url:
                                if relative_url.startswith('/'):
                                    document_url = f"https://pay2igr.igrmaharashtra.gov.in{relative_url}"
                                elif relative_url.startswith('http'):
                                    document_url = relative_url
                                else:
                                    document_url = f"https://pay2igr.igrmaharashtra.gov.in/{relative_url}"
                                links_data.append(document_url)
                                print(f"   ✅ Link {i+1}: {document_url}")
                        except Exception as e:
                            print(f"   ❌ Error extracting link {i+1}: {e}")

                    if links_data:
                        print(f"   💾 Processing {len(links_data)} links...")

                        # Save to JSON
                        save_links_to_json(
                            links_data, output_folder, year, village)

                        # Save to MongoDB
                        save_links_to_mongodb(
                            links_data, year, article_type, village, taluka, mongo_collection)

                        # Publish to Pub/Sub if available
                        if publisher and topic_path:
                            print(
                                f"   📤 Publishing {len(links_data)} URLs to Pub/Sub...")
                            published_count = publish_urls_to_pubsub(
                                publisher, topic_path, links_data, year, article_type, village, taluka)
                            if published_count > 0:
                                print(
                                    f"   ✅ Successfully published {published_count} URLs to Pub/Sub")
                            else:
                                print(f"   ⚠️ Failed to publish URLs to Pub/Sub")
                        else:
                            print(
                                f"   ⚠️ Pub/Sub not available, URLs only saved to MongoDB and JSON")

                        return True
                    else:
                        print("   ❌ No valid links extracted")
                        return False

            except Exception as extraction_error:
                print(f"   ❌ Link extraction failed: {extraction_error}")
                return False

        except PlaywrightError as e:
            print(f"❌ Playwright error: {e}")
            return False
        except Exception as e:
            print(f"❌ Unexpected error: {e}")
            return False
        finally:
            # Safe cleanup with error handling
            try:
                if page and not page.is_closed():
                    page.close()
                    print("   🔒 Page closed safely")
            except Exception as page_error:
                print(f"   ⚠️ Error closing page: {page_error}")

            try:
                if context:
                    context.close()
                    print("   🔒 Context closed safely")
            except Exception as context_error:
                print(f"   ⚠️ Error closing context: {context_error}")

            try:
                if browser:
                    browser.close()
                    print("   🔒 Browser closed safely")
            except Exception as browser_error:
                print(f"   ⚠️ Error closing browser: {browser_error}")


# ===========================
# Run
# ===========================
if __name__ == "__main__":
    VILLAGE_NAME = "वरळी"
    TALUKA_NAME = "मुंबई"
    DISTRICT_NAME = "मुंबई"
    START_YEAR = 2019
    END_YEAR = 2025
    ARTICLE_TYPE = "करारनामा"
    BASE_OUTPUT_FOLDER = "links_and_screenshots_single_flow"

    # Setup Pub/Sub
    print("🔧 Setting up Google Cloud Pub/Sub...")
    publisher, topic_path = setup_pubsub()
    if publisher is None:
        print("❌ Failed to setup Pub/Sub. Exiting...")
        exit(1)
    print("✅ Pub/Sub setup completed")

    # Connect to MongoDB
    mongo_collection = connect_to_mongodb()
    if mongo_collection is None:
        print("❌ Failed to connect to MongoDB. Exiting...")
        exit(1)

    print(f"\n🚀 Starting automated processing from {START_YEAR} to {END_YEAR}")
    print(
        f"📍 Village: {VILLAGE_NAME}, Taluka: {TALUKA_NAME}, District: {DISTRICT_NAME}")
    print(f"📄 Article Type: {ARTICLE_TYPE}")
    print("=" * 80)

    for year in range(START_YEAR, END_YEAR + 1):
        print(
            f"\n=== 📅 Processing Year: {year} for Village: {VILLAGE_NAME} ===")
        village_slug = VILLAGE_NAME.replace(" ", "_")
        # For links
        download_folder = os.path.join(
            BASE_OUTPUT_FOLDER, "links", village_slug, str(year))

        # Retry mechanism for each year
        max_retries = 3
        success = False

        for retry_attempt in range(max_retries):
            if retry_attempt > 0:
                print(
                    f"   🔄 Retry attempt {retry_attempt + 1}/{max_retries} for year {year}")
                time.sleep(15)  # Longer delay between retries

            try:
                success = test_login_page(
                    year=str(year),
                    district=DISTRICT_NAME,
                    taluka=TALUKA_NAME,
                    village=VILLAGE_NAME,
                    article_type=ARTICLE_TYPE,
                    output_folder=download_folder,
                    mongo_collection=mongo_collection,
                    publisher=publisher,
                    topic_path=topic_path
                )

                if success:
                    print(f"✅ Completed processing for year {year}")
                    break
                else:
                    print(
                        f"⚠️ Failed to process year {year} (attempt {retry_attempt + 1})")

            except Exception as retry_error:
                print(
                    f"   ❌ Error during retry {retry_attempt + 1}: {retry_error}")
                if retry_attempt == max_retries - 1:
                    print(f"   ❌ All retry attempts failed for year {year}")
                continue

        if not success:
            print(
                f"⚠️ Failed to process year {year} after {max_retries} attempts")
            print("⏭️ Continuing to next year...")
            continue

        # Add a delay between years to avoid overwhelming the server
        if year < END_YEAR:
            print(f"⏳ Waiting 10 seconds before processing next year...")
            time.sleep(10) 

    print(
        f"\n🎉 Completed processing all years from {START_YEAR} to {END_YEAR}")
    print("💾 All URLs have been saved to JSON files, MongoDB, and Pub/Sub")
