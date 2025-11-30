import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
import os

# =========================
# KAFKA CONFIG
# =========================
bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

TOPIC_VALIDATED = "order_validated"
TOPIC_ERROR = "order_error"
TOPIC_STOCK_ALERT = "stock_alert"


# =========================
# PRODUITS SHOPNOW+
# =========================
products = [
    {"id": 1, "name": "Laptop", "stock": 5},
    {"id": 2, "name": "Smartphone", "stock": 20},
    {"id": 3, "name": "Casque Audio", "stock": 12},
]


def pick_product():
    return random.choice(products)


# =========================
# FONCTION ROBUSTE POUR CONNECTER KAFKA
# =========================
def connect_kafka():
    while True:
        try:
            print("⏳ Tentative de connexion à Kafka…")
            producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("✅ Connecté à Kafka")
            return producer

        except Exception as e:
            print("❌ Kafka indisponible, nouvel essai dans 3 secondes…")
            print("   Détails :", e)
            time.sleep(3)


# =========================
# INITIALISER LE PRODUCTEUR
# =========================
producer = connect_kafka()

print("📦 Producteur ShopNow+ actif\n")


# =========================
# SIMULATION D'ÉVÉNEMENTS
# =========================
while True:
    product = pick_product()
    requested_qty = random.randint(1, 5)

    # Cas 1 → Commande impossible
    if product["stock"] < requested_qty:
        event = {
            "event": "order_error",
            "product_id": product["id"],
            "requested_qty": requested_qty,
            "available_qty": product["stock"],
            "timestamp": datetime.now().isoformat()
        }

        producer.send(TOPIC_ERROR, event)
        print("❌ envoyé (order_error) :", event)

    # Cas 2 → Commande validée
    else:
        product["stock"] -= requested_qty

        event = {
            "event": "order_validated",
            "product_id": product["id"],
            "ordered_qty": requested_qty,
            "remaining": product["stock"],
            "timestamp": datetime.now().isoformat()
        }

        producer.send(TOPIC_VALIDATED, event)
        print("✅ envoyé (order_validated) :", event)

        # Alerte stock faible
        if product["stock"] < 10:
            alert = {
                "event": "stock_alert",
                "product_id": product["id"],
                "remaining": product["stock"],
                "timestamp": datetime.now().isoformat()
            }

            producer.send(TOPIC_STOCK_ALERT, alert)
            print("⚠️ envoyé (stock_alert) :", alert)

    time.sleep(2)
