"""
transform.py
-------------
Step 2 of the pipeline: take the most recent raw weather JSON file
and reshape it into a clean, tabular CSV — one row per hour.

This is the "Transform" part of ETL.
"""

import json
import os
import glob
import pandas as pd
from datetime import datetime

RAW_DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")
PROCESSED_DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "processed")


def find_latest_raw_file() -> str:
    """
    Find the most recently created JSON file in data/raw/.
    """
    pattern = os.path.join(RAW_DATA_DIR, "*.json")
    files = glob.glob(pattern)

    if not files:
        raise FileNotFoundError(
            f"No raw JSON files found in {RAW_DATA_DIR}. "
            "Run ingest.py first."
        )

    # Pick the file with the most recent modification time
    latest_file = max(files, key=os.path.getmtime)
    return latest_file


def load_raw_data(filepath: str) -> dict:
    """Load a raw JSON file from disk."""
    with open(filepath, "r") as f:
        return json.load(f)


def transform_to_dataframe(raw_data: dict) -> pd.DataFrame:
    """
    Convert the nested 'hourly' block into a flat pandas DataFrame,
    one row per hour, with city/country attached to every row.
    """
    hourly = raw_data["hourly"]

    df = pd.DataFrame({
        "time": hourly["time"],
        "temperature_c": hourly["temperature_2m"],
        "precipitation_probability_pct": hourly["precipitation_probability"],
    })

    # Convert the time column to a real datetime type, not just text
    df["time"] = pd.to_datetime(df["time"])

    # Attach metadata so every row is self-describing
    meta = raw_data.get("_meta", {})
    df["city"] = meta.get("city", "unknown")
    df["country"] = meta.get("country", "unknown")

    # A bit of basic cleaning: drop any rows with missing temperature data
    before = len(df)
    df = df.dropna(subset=["temperature_c"])
    after = len(df)
    if before != after:
        print(f"Dropped {before - after} rows with missing temperature data")

    return df


def save_processed_data(df: pd.DataFrame, source_filename: str) -> str:
    """Save the cleaned DataFrame as a CSV."""
    os.makedirs(PROCESSED_DATA_DIR, exist_ok=True)

    base_name = os.path.splitext(os.path.basename(source_filename))[0]
    output_filename = f"{base_name}_processed.csv"
    output_path = os.path.join(PROCESSED_DATA_DIR, output_filename)

    df.to_csv(output_path, index=False)
    return output_path


def main():
    print("Looking for the latest raw data file...")
    latest_file = find_latest_raw_file()
    print(f"Found: {latest_file}")

    raw_data = load_raw_data(latest_file)

    print("Transforming data...")
    df = transform_to_dataframe(raw_data)
    print(f"Transformed {len(df)} rows")
    print(df.head())  # quick preview in the terminal

    output_path = save_processed_data(df, latest_file)
    print(f"Saved processed data to: {output_path}")


if __name__ == "__main__":
    main()