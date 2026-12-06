
import os
import json
import requests
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("OPENAQ_API_KEY")
BASE_URL = "https://api.openaq.org/v3"

HEADERS = {
    "X-API-Key": API_KEY
}


def get_locations():
    url = f"{BASE_URL}/locations"

    params = {
        "limit": 1000,
        "page": 1
    }

    response = requests.get(
        url,
        headers=HEADERS,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    return response.json().get("results", [])


def get_sensors(location_id):
    url = f"{BASE_URL}/locations/{location_id}/sensors"

    response = requests.get(
        url,
        headers=HEADERS,
        params={"limit": 1000, "page": 1},
        timeout=30
    )

    response.raise_for_status()

    return response.json().get("results", [])


def main():

    if not API_KEY:
        print("API key not found!")
        return

    print("Getting air quality locations...")

    locations = get_locations()

    all_sensors = []

    for location in locations:

        location_id = location.get("id")
        location_name = location.get("name")

        print(f"Checking: {location_name}")

        try:
            sensors = get_sensors(location_id)

            for sensor in sensors:

                parameter = sensor.get("parameter", {})
                name = parameter.get("name")

                if name in ["pm25", "pm10"]:

                    record = {
                        "location_id": location_id,
                        "location": location_name,
                        "sensor_id": sensor.get("id"),
                        "parameter": name,
                        "unit": parameter.get("units")
                    }

                    all_sensors.append(record)

        except requests.exceptions.RequestException as error:
            print(f"Error: {error}")

    # Save sensor information
    with open("air_quality_sensors.json", "w", encoding="utf-8") as file:
        json.dump(all_sensors, file, indent=4, ensure_ascii=False)

    print("\n================================")
    print("AIR QUALITY DATA COLLECTION")
    print("================================")
    print(f"Locations checked: {len(locations)}")
    print(f"PM sensors found: {len(all_sensors)}")
    print("Data saved successfully!")
    print("File: air_quality_sensors.json")


if __name__ == "__main__":
    main()
