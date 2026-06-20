"""
ingest.py
----------
Step 1 of the pipeline: pull current weather data from the free
Open-Meteo API and save it locally as a timestamped JSON file.

This is the "Extract" part of ETL. No API key needed.
"""

import requests
import json
import os
from datetime import datetime

# ---- Config ----
CITY_NAME = "Johannesburg"
RAW_DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw")


def get_coordinates(city_name: str) -> dict:
    """
    Turn a city name into latitude/longitude using Open-Meteo's
    free geocoding API.
    """
    url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {"name": city_name, "count": 1}

    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()  # crash loudly if the request failed
    data = response.json()

    if "results" not in data or len(data["results"]) == 0:
        raise ValueError(f"Could not find coordinates for city: {city_name}")

    result = data["results"][0]
    return {
        "name": result["name"],
        "latitude": result["latitude"],
        "longitude": result["longitude"],
        "country": result.get("country", "unknown"),
    }


def fetch_weather(latitude: float, longitude: float) -> dict:
    """
    Fetch current weather + a short hourly forecast for given coordinates.
    """
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "hourly": "temperature_2m,precipitation_probability",
        "forecast_days": 1,
    }

    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    return response.json()


def save_raw_data(data: dict, city_name: str) -> str:
    """
    Save the raw API response to disk as JSON, with a timestamp
    in the filename so each day's pull is kept separately.
    This mimics landing raw data in a Blob Storage container.
    """
    os.makedirs(RAW_DATA_DIR, exist_ok=True)

    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    safe_city = city_name.lower().replace(" ", "_")
    filename = f"{safe_city}_{timestamp}.json"
    filepath = os.path.join(RAW_DATA_DIR, filename)

    with open(filepath, "w") as f:
        json.dump(data, f, indent=2)

    return filepath


def main():
    print(f"Looking up coordinates for {CITY_NAME}...")
    location = get_coordinates(CITY_NAME)
    print(f"Found: {location['name']}, {location['country']} "
          f"({location['latitude']}, {location['longitude']})")

    print("Fetching weather data...")
    weather_data = fetch_weather(location["latitude"], location["longitude"])

    weather_data["_meta"] = {
        "city": location["name"],
        "country": location["country"],
        "fetched_at": datetime.now().isoformat(),
    }

    filepath = save_raw_data(weather_data, location["name"])
    print(f"Saved raw weather data to: {filepath}")


if __name__ == "__main__":
    main() 