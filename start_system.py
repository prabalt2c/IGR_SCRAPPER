#!/usr/bin/env python3
"""
Startup script for IGR Pub/Sub Screenshot System
Provides an interactive menu to run different components
"""

import os
import sys
import subprocess
import time
from typing import List, Optional


def print_banner():
    """Print system banner"""
    print("=" * 70)
    print("🚀 IGR Pub/Sub Screenshot System")
    print("=" * 70)
    print("Distributed screenshot processing with Google Cloud Pub/Sub")
    print("and automatic IP rotation (5 URLs per IP)")
    print("=" * 70)


def check_dependencies() -> bool:
    """Check if all required dependencies are installed"""
    print("🔍 Checking dependencies...")

    required_packages = [
        "google.cloud.pubsub_v1",
        "google.oauth2",
        "pymongo",
        "playwright",
        "PIL"
    ]

    missing_packages = []

    for package in required_packages:
        try:
            if package == "google.cloud.pubsub_v1":
                import google.cloud.pubsub_v1
            elif package == "google.oauth2":
                import google.oauth2
            elif package == "pymongo":
                import pymongo
            elif package == "playwright":
                import playwright
            elif package == "PIL":
                import PIL
            print(f"   ✅ {package}")
        except ImportError:
            print(f"   ❌ {package}")
            missing_packages.append(package)

    if missing_packages:
        print(f"\n⚠️ Missing packages: {', '.join(missing_packages)}")
        print("Please run: pip install -r requirements.txt")
        return False

    print("✅ All dependencies are installed")
    return True


def check_files() -> bool:
    """Check if all required files exist"""
    print("\n🔍 Checking required files...")

    required_files = [
        "config.py",
        "pubsub_publisher.py",
        "fourbrowsers_pubsub.py",
        "linksmongo.py",
        "test_pubsub.py"
    ]

    missing_files = []

    for file in required_files:
        if os.path.exists(file):
            print(f"   ✅ {file}")
        else:
            print(f"   ❌ {file}")
            missing_files.append(file)

    if missing_files:
        print(f"\n⚠️ Missing files: {', '.join(missing_files)}")
        return False

    print("✅ All required files are present")
    return True


def check_credentials() -> bool:
    """Check if Google Cloud credentials exist"""
    print("\n🔍 Checking Google Cloud credentials...")

    credentials_file = "ken-cloud-436408-tsbridge-sa.json"

    if os.path.exists(credentials_file):
        print(f"   ✅ {credentials_file}")
        return True
    else:
        print(f"   ❌ {credentials_file}")
        print("⚠️ Google Cloud credentials file not found")
        print("Please ensure the service account JSON file is in the project root")
        return False


def run_command(command: List[str], description: str) -> bool:
    """Run a command and return success status"""
    print(f"\n🚀 {description}")
    print(f"Command: {' '.join(command)}")
    print("-" * 50)

    try:
        result = subprocess.run(command, check=True, capture_output=False)
        print(f"✅ {description} completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ {description} failed with exit code {e.returncode}")
        return False
    except KeyboardInterrupt:
        print(f"\n🛑 {description} interrupted by user")
        return False


def run_test_suite() -> bool:
    """Run the test suite to verify system setup"""
    print("\n🧪 Running test suite...")
    return run_command([sys.executable, "test_pubsub.py"], "Test Suite")


def run_url_extraction() -> bool:
    """Run URL extraction from IGR website"""
    print("\n📥 Running URL extraction...")
    return run_command([sys.executable, "linksmongo.py"], "URL Extraction")


def run_pubsub_publisher() -> bool:
    """Run Pub/Sub publisher to distribute URLs"""
    print("\n📤 Running Pub/Sub publisher...")
    return run_command([sys.executable, "pubsub_publisher.py"], "Pub/Sub Publisher")


def run_screenshot_processor() -> bool:
    """Run screenshot processor to consume URLs from Pub/Sub"""
    print("\n📸 Running screenshot processor...")
    return run_command([sys.executable, "fourbrowsers_pubsub.py"], "Screenshot Processor")


def show_menu() -> None:
    """Show the main menu"""
    print("\n📋 Main Menu")
    print("=" * 30)
    print("1. 🔍 Run Test Suite")
    print("2. 📥 Extract URLs from IGR")
    print("3. 📤 Publish URLs to Pub/Sub")
    print("4. 📸 Process Screenshots (Consume from Pub/Sub)")
    print("5. 🚀 Run Complete Workflow")
    print("6. ⚙️ Show Configuration")
    print("7. 📚 Show Help")
    print("0. 🚪 Exit")
    print("=" * 30)


def run_complete_workflow() -> None:
    """Run the complete workflow from start to finish"""
    print("\n🚀 Running Complete Workflow")
    print("=" * 40)

    steps = [
        ("URL Extraction", run_url_extraction),
        ("Pub/Sub Publishing", run_pubsub_publisher),
        ("Screenshot Processing", run_screenshot_processor)
    ]

    for step_name, step_func in steps:
        print(f"\n📋 Step: {step_name}")
        print("-" * 30)

        if not step_func():
            print(f"❌ Workflow failed at step: {step_name}")
            return

        print(f"✅ {step_name} completed")

        if step_name != "Screenshot Processing":
            print("⏳ Waiting 5 seconds before next step...")
            time.sleep(5)

    print("\n🎉 Complete workflow finished successfully!")


def show_help() -> None:
    """Show help information"""
    print("\n📚 Help & Documentation")
    print("=" * 40)
    print("This system implements a distributed architecture for processing")
    print("IGR (Indian Government Records) URLs with automatic IP rotation.")
    print("\n🏗️ Architecture:")
    print("  linksmongo.py → MongoDB → pubsub_publisher.py → Pub/Sub → fourbrowsers_pubsub.py")
    print("\n🔑 Key Features:")
    print("  • IP Rotation: Changes IP after every 5 URLs")
    print("  • Batch Processing: Groups URLs for efficiency")
    print("  • Google Cloud Pub/Sub: Distributed message queuing")
    print("  • MongoDB Integration: Persistent storage")
    print("\n📖 Usage:")
    print("  1. Extract URLs from IGR website")
    print("  2. Publish URLs to Pub/Sub in batches")
    print("  3. Process URLs with IP rotation")
    print("\n📁 Output:")
    print("  • Screenshots saved to organized folders")
    print("  • Processing results in JSON format")
    print("  • Detailed logs for monitoring")
    print("\n🔧 Configuration:")
    print("  • Edit config.py for system settings")
    print("  • Set environment variables for overrides")
    print("  • Use test_pubsub.py to verify setup")


def main():
    """Main function"""
    print_banner()

    # Check system readiness
    if not check_dependencies():
        print("\n❌ System not ready. Please install missing dependencies.")
        return

    if not check_files():
        print("\n❌ System not ready. Please ensure all files are present.")
        return

    if not check_credentials():
        print("\n❌ System not ready. Please check Google Cloud credentials.")
        return

    print("\n✅ System is ready to use!")

    # Main menu loop
    while True:
        show_menu()

        try:
            choice = input("\nEnter your choice (0-7): ").strip()

            if choice == "0":
                print("\n👋 Goodbye!")
                break
            elif choice == "1":
                run_test_suite()
            elif choice == "2":
                run_url_extraction()
            elif choice == "3":
                run_pubsub_publisher()
            elif choice == "4":
                run_screenshot_processor()
            elif choice == "5":
                run_complete_workflow()
            elif choice == "6":
                print("\n⚙️ Configuration:")
                subprocess.run([sys.executable, "config.py"])
            elif choice == "7":
                show_help()
            else:
                print("❌ Invalid choice. Please enter a number between 0-7.")

            if choice in ["1", "2", "3", "4", "5"]:
                input("\nPress Enter to continue...")

        except KeyboardInterrupt:
            print("\n\n🛑 Interrupted by user. Exiting...")
            break
        except Exception as e:
            print(f"\n❌ Unexpected error: {e}")
            input("Press Enter to continue...")


if __name__ == "__main__":
    main()
