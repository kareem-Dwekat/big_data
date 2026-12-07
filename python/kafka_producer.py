
import json
from pathlib import Path
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Kafka settings
KAFKA_SERVER = "127.0.0.1:9092"
TOPIC_NAME = "air_quality_raw"

# JSON file path
DATA_FILE = Path(__file__).parent / "air_quality_measurements.json"


def create_producer():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda data: json.dumps(data).encode("utf-8"),
        acks="all",
        retries=5
    )

    return producer


def send_data():

    # Check if the data file exists
    if not DATA_FILE.exists():
        print("Error: Data file not found!")
        return

    # Read JSON data
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as file:
            measurements = json.load(file)

    except (json.JSONDecodeError, OSError) as error:
        print("Error reading JSON file:", error)
        return

    # Check data format
    if not isinstance(measurements, list):
        print("Error: JSON data must be a list!")
        return

    print(f"Loaded {len(measurements)} records.")

    producer = None
    sent_count = 0

    try:
        # Connect to Kafka
        producer = create_producer()

        print("Connected to Kafka!")
        print("Sending data...")

        # Send each record to Kafka
        for record in measurements:

            future = producer.send(TOPIC_NAME, value=record)

            # Wait for Kafka confirmation
            future.get(timeout=10)

            sent_count += 1

        # Wait until all messages are delivered
        producer.flush()

        print("==============================")
        print("KAFKA PRODUCER")
        print("==============================")
        print(f"Records sent successfully: {sent_count}")
        print(f"Topic: {TOPIC_NAME}")
        print("Sending completed!")

    except KafkaError as error:
        print("Kafka Error:", error)

    except Exception as error:
        print("Unexpected Error:", error)

    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    send_data()
