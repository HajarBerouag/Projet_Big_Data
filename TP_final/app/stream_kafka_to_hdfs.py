from kafka import KafkaConsumer
import json
import pyhdfs
import time
import os

# =========================
# CONFIG
# =========================
BOOTSTRAP_SERVERS = "kafka:9092"
TOPICS = ["order_validated", "order_error", "stock_alert"]

HDFS_HOSTS = "namenode:9870"
HDFS_USER = "root"
HDFS_PATH = "/shopnow/stream/events.jsonl"

# =========================
# HDFS Client
# =========================
fs = pyhdfs.HdfsClient(hosts=HDFS_HOSTS, user_name=HDFS_USER)

def wait_hdfs():
    print("[stream] Vérification HDFS...")
    while True:
        try:
            fs.get_home_directory()
            print("[stream] HDFS OK")
            return
        except Exception:
            print("[stream] HDFS pas prêt, attente...")
            time.sleep(3)

wait_hdfs()

# Créer dossier s'il n'existe pas
dir_ = os.path.dirname(HDFS_PATH)
if not fs.exists(dir_):
    fs.mkdirs(dir_)

# Créer fichier si absent
if not fs.exists(HDFS_PATH):
    fs.create(HDFS_PATH, b"")

# =========================
# Kafka Consumer
# =========================
consumer = KafkaConsumer(
    *TOPICS,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print("[stream] Ingestion Kafka → HDFS activée")

# =========================
# Boucle principale
# =========================
for msg in consumer:
    event = msg.value

    print(f"[stream] {msg.topic} → HDFS")

    line = (json.dumps({
        "topic": msg.topic,
        "event": event,
        "timestamp": time.time()
    }) + "\n").encode("utf-8")

    # Append dans fichier HDFS
    fs.append(HDFS_PATH, line)
