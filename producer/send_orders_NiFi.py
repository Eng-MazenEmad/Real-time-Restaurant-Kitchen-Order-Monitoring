import time
from pathlib import Path
from kafka import KafkaProducer

# Target test file inside raw_batches
CSV_FILE = Path("data/raw_batches/orders_batch_01.csv")

# Switch to ["kitchen_kafka:29092"] if running inside Docker
BROKERS = ["localhost:9092"]
TOPIC = "kitchen-orders-raw"


def main():
    if not CSV_FILE.exists():
        print(f"Missing file: {CSV_FILE}")
        return

    content = CSV_FILE.read_text(encoding="utf-8-sig").strip()
    if not content:
        print("File is empty.")
        return

    producer = KafkaProducer(
        bootstrap_servers=BROKERS,
        value_serializer=lambda v: v.encode("utf-8"),
    )

    try:
        producer.send(TOPIC, value=content)
        producer.flush()
        time.sleep(0.2)
        print(f"Sent full file ({len(content)} bytes) to {TOPIC}.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()