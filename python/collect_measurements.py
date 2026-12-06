
import os
import json
import time
import requests
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("OPENAQ_API_KEY")
BASE_URL = "https://api.openaq.org/v3"
TARGET = 10000

HEADERS = {
    "X-API-Key": API_KEY
}

# Get measurements from the last two years
date_to = datetime.now(timezone.utc)
date_from = date_to - timedelta(days=730)

PARAMS = {
    "limit": 1000,
    "page": 1,
    "datetime_from": date_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
    "datetime_to": date_to.strftime("%Y-%m-%dT%H:%M:%SZ")
}


def get_measurements(sensor):

    sensor_id = sensor["sensor_id"]
    url = f"{BASE_URL}/sensors/{sensor_id}/measurements"

    for attempt in range(4):

        try:
            response = requests.get(
                url,
                headers=HEADERS,
                params=PARAMS,
                timeout=30
            )

            if response.status_code == 429:
                time.sleep(5 * (attempt + 1))
                continue

            response.raise_for_status()

            results = response.json().get("results", [])
            records = []

            for item in results:

                period = item.get("period", {})
                date_info = period.get("datetimeFrom") or {}

                parameter = item.get("parameter") or {}

                timestamp = date_info.get("utc")

                if timestamp is None:
                    continue

                record = {
                    "location_id": sensor.get("location_id"),
                    "location": sensor.get("location"),
                    "sensor_id": sensor_id,
                    "parameter": parameter.get(
                        "name", sensor.get("parameter")
                    ),
                    "value": item.get("value"),
                    "unit": parameter.get(
                        "units", sensor.get("unit")
                    ),
                    "timestamp": timestamp
                }

                records.append(record)

            return records

        except requests.exceptions.RequestException as error:
            print(f"Sensor {sensor_id}: {error}")
            time.sleep(2)

    return []


def save_data(records):

    with open(
            "air_quality_measurements.json",
            "w",
            encoding="utf-8"
    ) as file:

        json.dump(
            records[:TARGET],
            file,
            indent=4,
            ensure_ascii=False
        )


def main():

    if not API_KEY:
        print("API key not found!")
        return

    with open(
            "air_quality_sensors.json",
            "r",
            encoding="utf-8"
    ) as file:

        sensors = json.load(file)

    all_records = []
    seen = set()

    print("Starting measurements collection...")

    # Process sensors in small groups
    for start in range(0, len(sensors), 8):

        batch = sensors[start:start + 8]

        with ThreadPoolExecutor(max_workers=4) as executor:

            tasks = [
                executor.submit(get_measurements, sensor)
                for sensor in batch
            ]

            for task in as_completed(tasks):

                records = task.result()

                for record in records:

                    key = (
                        record["sensor_id"],
                        record["timestamp"]
                    )

                    if key not in seen:
                        seen.add(key)
                        all_records.append(record)

                    if len(all_records) >= TARGET:
                        break

                if len(all_records) >= TARGET:
                    break

        save_data(all_records)

        print(
            f"Collected: {min(len(all_records), TARGET)} / {TARGET}"
        )

        if len(all_records) >= TARGET:
            break

    print("\n==============================")
    print("AIR QUALITY DATA COLLECTION")
    print("==============================")
    print(f"Total records: {min(len(all_records), TARGET)}")
    print("Saved file: air_quality_measurements.json")

    if len(all_records) >= TARGET:
        print("10,000 records collected successfully!")
    else:
        print("Not enough records available.")
        print("More sensors or a wider date range may be needed.")


if __name__ == "__main__":
    main()
