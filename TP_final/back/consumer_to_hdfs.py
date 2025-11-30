from kafka import KafkaConsumer
import json
import os
from datetime import datetime

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPICS = ["commande_validee", "stock_mis_a_jour"]

# Dossier local qui simule HDFS raw
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(BASE_DIR, "hdfs_simule", "ecommerce", "raw")

def ensure_dirs():
    os.makedirs(RAW_DIR, exist_ok=True)

def get_output_file(topic):
    # Un fichier par topic et par jour
    day = datetime.utcnow().strftime("%Y-%m-%d")
    return os.path.join(RAW_DIR, f"{topic}_{day}.json")

def main():
    ensure_dirs()
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    print("[CONSUMER] En écoute sur :", TOPICS)
    for msg in consumer:
        topic = msg.topic
        value = msg.value

        output_file = get_output_file(topic)
        with open(output_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(value) + "\n")

        print(f"[CONSUMER] {topic} -> {output_file}")

if __name__ == "__main__":
    main()
