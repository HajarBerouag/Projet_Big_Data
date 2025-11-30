from kafka import KafkaConsumer
import pyhdfs
import os
import time
import json

# =========================
# CONFIG SHOPNOW+
# =========================
BOOTSTRAP_SERVERS = "kafka:9092"
TOPICS = ["order_validated", "order_error", "stock_alert"]

HDFS_HOSTS = "namenode:9870"
HDFS_USER = "root"
HDFS_OUTPUT_PATH = "/shopnow/events.log"

# =========================
# FONCTIONS HDFS
# =========================
def wait_for_hdfs(fs, timeout_sec=60):
    """Attend que le namenode réponde"""
    start = time.time()
    while True:
        try:
            fs.get_home_directory()
            print("[consumer] HDFS OK ✅")
            return
        except Exception:
            if time.time() - start > timeout_sec:
                raise RuntimeError("HDFS timeout ❌")
            print("[consumer] HDFS pas prêt, on attend...")
            time.sleep(3)

def check_hdfs_datanodes(fs):
    """
    Vérifie que HDFS détecte au moins un DataNode.
    Résout l'erreur :
    HdfsIOException: Failed to find datanode
    """
    try:
        status = fs.get_disk_status()
        # Cette commande marche seulement si un datanode répond
        print("📊 DataNode détecté → OK")
        return True
    except Exception:
        raise RuntimeError(
            "❌ Aucun DataNode détecté ! Vérifie avec : docker ps | grep datanode"
        )

def safe_append(fs, path, data: bytes, retries=20):
    """Append robuste"""
    last_exc = None
    for i in range(retries):
        try:
            fs.append(path, data)
            return
        except pyhdfs.HdfsHttpException as e:
            msg = str(e)
            if "AlreadyBeingCreatedException" in msg or "RecoveryInProgressException" in msg:
                print(f"[consumer] HDFS occupé, retry {i+1}/{retries}")
                last_exc = e
                time.sleep(0.5 * (i+1))
                continue
            raise
    raise last_exc or RuntimeError("Append impossible ❌")


# =========================
# CLIENT HDFS
# =========================
fs = pyhdfs.HdfsClient(hosts=HDFS_HOSTS, user_name=HDFS_USER)

wait_for_hdfs(fs)
check_hdfs_datanodes(fs)  # *** FONCTION AJOUTÉE ICI ***

# Créer dossier si inexistant
hdfs_dir = os.path.dirname(HDFS_OUTPUT_PATH)
if not fs.exists(hdfs_dir):
    fs.mkdirs(hdfs_dir)

# Créer fichier si inexistant
if not fs.exists(HDFS_OUTPUT_PATH):
    fs.create(HDFS_OUTPUT_PATH, b"")

# =========================
# KAFKA CONSUMER
# =========================
consumer = KafkaConsumer(
    *TOPICS,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="shopnow-consumer",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
)

print("[consumer] En écoute sur :", TOPICS)

# =========================
# CONSOMMATION
# =========================
try:
    for msg in consumer:
        event = msg.value
        topic = msg.topic

        print(f"\n📩 Nouveau message ({topic}) :")
        print(json.dumps(event, indent=2))

        # Format HDFS
        line = (json.dumps({
            "topic": topic,
            "event": event,
            "timestamp": time.time()
        }) + "\n").encode("utf-8")

        safe_append(fs, HDFS_OUTPUT_PATH, line)

        if topic == "order_error":
            print("❌ Commande refusée")
        elif topic == "stock_alert":
            print("⚠️ Stock faible")
        elif topic == "order_validated":
            print("✅ Commande validée")

except KeyboardInterrupt:
    print("\n[consumer] Arrêt manuel")
finally:
    consumer.close()
