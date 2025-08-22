# from pathlib import Path
# import os
# import base64
# import capsolver

# # Get your API key from your CapSolver dashboard
# capsolver.api_key = "CAP-CAAF9748388BC7C940BEEE71BD3CF3656AB0E10816D3E4A11888B2AFB98C5E84"

# img_path = os.path.join(Path(__file__).resolve().parent,"captcha_new_processed.png")
# with open(img_path,'rb') as f:
#     solution = capsolver.solve({
#         "type":"ImageToTextTask",
#         "module":"common",
#         "body":base64.b64encode(f.read()).decode("utf8"),
#         "case":True,
#         "websiteURL": "https://pay2igr.igrmaharashtra.gov.in/eDisplay/Propertydetails/index"
#     })
#     print(solution)

# # get current balance
# balance = capsolver.balance()
# # print the current balance
# print(balance)

import os
from pathlib import Path
import google.generativeai as genai

# --- Configuration ---
# IMPORTANT: For production, load your API key from environment variables
# e.g., os.getenv("GEMINI_API_KEY")
genai.configure(api_key="AIzaSyABuCaClZWGKf3IiokwM_NJBJEtdMPjbAo")

# Model Configuration
MODEL_CONFIG = {
    "temperature": 0.2,
    "top_p": 1,
    "top_k": 32,
    "max_output_tokens": 4096,
}


# Initialize the Gemini model (once)
model = genai.GenerativeModel(
    model_name="gemini-2.5-flash",
    generation_config=MODEL_CONFIG
)

# --- Helper Functions ---


def prepare_image_for_gemini(image_path: str) -> list:
    """
    Validates an image path and prepares it for the Gemini API.

    Args:
        image_path (str): The path to the image file.

    Returns:
        list: A list containing a dictionary with mime_type and image data.

    Raises:
        FileNotFoundError: If the image file does not exist.
    """
    img = Path(image_path)
    if not img.exists():
        raise FileNotFoundError(f"Image not found: {image_path}")
    return [{"mime_type": "image/png", "data": img.read_bytes()}]


def get_gemini_ocr_output(image_path: str, system_prompt: str, user_prompt: str) -> tuple:
    """
    Sends an image and prompts to the Gemini model for OCR and returns the response.

    Args:
        image_path (str): The path to the image file.
        system_prompt (str): The system prompt for the model.
        user_prompt (str): The user prompt for the model.

    Returns:
        tuple: A tuple containing (response_text, input_tokens, output_tokens).
    """
    image_info = prepare_image_for_gemini(image_path)
    input_prompt = [system_prompt, image_info[0], user_prompt]

    response = model.generate_content(input_prompt)

    # Handle missing usage_metadata gracefully
    try:
        input_tokens = response.usage_metadata.prompt_token_count
        output_tokens = response.usage_metadata.candidates_token_count
    except AttributeError:
        # Newer versions of Google AI library don't have usage_metadata
        input_tokens = 0
        output_tokens = 0

    return response.text, input_tokens, output_tokens

# --- Main Function for Text Extraction ---


def extract_text_from_image(image_path: str) -> dict:
    """
    Extracts all visible text from an image using the Gemini API.

    Args:
        image_path (str): The file path to the image (e.g., "my_image.png").

    Returns:
        dict: A dictionary containing:
            - "extracted_text": The transcribed text from the image.
            - "tokens": A dictionary with "input_tokens" and "output_tokens" used.
    """
    # Define system prompt for general OCR
    system_prompt = (
        "You are an advanced OCR system capable of extracting all visible text from an image. "
        "Your task is to accurately transcribe all text present in the image."
    )

    # Define user prompt for general OCR
    user_prompt = "Extract all text from the image. Return only the extracted text, without any additional formatting or explanation."

    try:
        extracted_text, input_tokens, output_tokens = get_gemini_ocr_output(
            image_path, system_prompt, user_prompt
        )

        return extracted_text.strip()
    except FileNotFoundError as e:
        print(f"Error: {e}")
        return {"error": str(e)}
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        return {"error": str(e)}

# # --- Example Usage ---
# if __name__ == '__main__':
#     # Create a dummy image file for demonstration if it doesn't exist
#     # In a real scenario, you would replace this with your actual image path.
#     dummy_image_path = "captcha_new.png"
#     if not Path(dummy_image_path).exists():
#         print(f"Please place an image file named '{dummy_image_path}' in the same directory.")
#         print("For example, you can save the image from the prompt as 'h7Wy2X.png'.")
#         # You might want to exit or handle this more gracefully in a real app
#         exit()

#     print(f"Attempting to extract text from: {dummy_image_path}")
#     result = extract_text_from_image(dummy_image_path)

#     print(result)
