import os
import json
from datetime import datetime
from kafka import KafkaConsumer

TOPIC = "orders"
OUTPUT_DIR = "/data/orders_events"
os.makedirs(OUTPUT_DIR, exist_ok=True)
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "orders_events.jsonl")

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers="kafka:9092",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="shopnow-hdfs-writer"
    )
    print(f"[CONSUMER] Connecté à Kafka, topic='{TOPIC}'")
    print(f"[CONSUMER] Écriture dans {OUTPUT_FILE}")

    with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
        for msg in consumer:
            event = msg.value
            event["kafka_ingest_time"] = datetime.utcnow().isoformat() + "Z"
            line = json.dumps(event, ensure_ascii=False)
            f.write(line + "\n")
            f.flush()
            print("[CONSUMER] Event reçu et écrit :", event.get("order_id"))

if __name__ == "__main__":
    main()
