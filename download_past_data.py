import os
import requests
import zipfile
from io import BytesIO

BASE_URL = "https://data.binance.vision/data/spot/monthly/klines"

def download_and_extract(symbol: str, interval: str, months: list, output_dir="past_data"):
    symbol = symbol.upper()
    interval = interval.lower()

    # Create base directory
    base_path = os.path.join(output_dir, symbol, interval)
    os.makedirs(base_path, exist_ok=True)

    for month in months:
        file_name = f"{symbol}-{interval}-{month}.zip"
        url = f"{BASE_URL}/{symbol}/{interval}/{file_name}"

        csv_name = file_name.replace(".zip", ".csv")
        if os.path.exists(os.path.join(base_path, csv_name)):
            print(f"⏭ Skipping {month}, already exists")
            continue

        print(f"Downloading: {url}")

        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
        except Exception as e:
            print(f"❌ Failed: {file_name} -> {e}")
            continue

        # Save zip file
        zip_path = os.path.join(base_path, file_name)
        with open(zip_path, "wb") as f:
            f.write(response.content)

        print(f"✔ Downloaded: {file_name}")

        # Extract
        try:
            with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                zip_ref.extractall(base_path)
            print(f"📦 Extracted: {file_name}")
        except zipfile.BadZipFile:
            print(f"⚠ Not a valid zip: {file_name}")

        # Optional: delete zip after extraction
        os.remove(zip_path)

    print("\n✅ Done!")


if __name__ == "__main__":
    # Existing pairs
    symbols = [
        "BTCUSDT",
        "DOGEUSDT", 
        "ETHUSDT",
        "SOLUSDT",
        # Additional popular pairs
        "ADAUSDT",
        "BNBUSDT",
        "LINKUSDT",
        "XRPUSDT",
        "ATAUSDT",
        "DOTUSDT",
        "LTCUSDT",
        "AVAXUSDT"
    ]
    
    intervals = ["5m"]  # Focus on 5m interval to match existing data
    
    # One year before current date (April 18, 2026) - from April 2025 to April 2026
    months = [
        "2022-01", "2022-02", "2022-03", "2022-04", "2022-05", "2022-06", "2022-07", "2022-08", "2022-09", "2022-10", "2022-11", "2022-12",
        "2023-01", "2023-02", "2023-03", "2023-04", "2023-05", "2023-06", "2023-07", "2023-08", "2023-09", "2023-10", "2023-11", "2023-12",
        "2024-01", "2024-02", "2024-03", "2024-04", "2024-05", "2024-06", "2024-07", "2024-08", "2024-09", "2024-10", "2024-11", "2024-12",
        "2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06", "2025-07", "2025-08", "2025-09", "2025-10", "2025-11", "2025-12",
        "2026-01", "2026-02", "2026-03", "2026-04"
    ]
    
    output_dir = os.environ.get("EPOCHALQUANT_PAST_DATA_DIR", "past_data")

    for symbol in symbols:
        download_and_extract(symbol, "5m", months, output_dir=output_dir)