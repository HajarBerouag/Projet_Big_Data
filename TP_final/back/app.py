from flask import Flask, jsonify, request, session
from flask_cors import CORS
import json
import os
from datetime import datetime
import uuid
from kafka import KafkaProducer


app = Flask(__name__)
app.secret_key = "change_me_for_prod"

# --- CORS ---
CORS(
    app,
    resources={r"/api/*": {"origins": "http://localhost:8082"}},
    supports_credentials=True
)

# ---------- Kafka Producer ----------
def create_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers="kafka:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("[KAFKA] Producer connecté à kafka:9092")
        return producer
    except Exception as e:
        print("[KAFKA] Erreur de connexion Kafka:", e)
        return None

kafka_producer = create_kafka_producer()


# ---------- Chemins fichiers ----------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PRODUCTS_FILE = os.path.join(BASE_DIR, "products.json")
ORDERS_FILE = os.path.join(BASE_DIR, "orders.json")


# ---------- Utils JSON ----------
def load_products():
    if not os.path.exists(PRODUCTS_FILE):
        return []
    with open(PRODUCTS_FILE, "r", encoding="utf-8") as f:
        return json.load(f)

def save_products(products):
    with open(PRODUCTS_FILE, "w", encoding="utf-8") as f:
        json.dump(products, f, indent=2, ensure_ascii=False)

def load_orders():
    if not os.path.exists(ORDERS_FILE):
        return []
    with open(ORDERS_FILE, "r", encoding="utf-8") as f:
        return json.load(f)

def save_orders(orders):
    with open(ORDERS_FILE, "w", encoding="utf-8") as f:
        json.dump(orders, f, indent=2, ensure_ascii=False)


# ---------- Gestion Panier ----------
def get_cart():
    return session.get("cart", [])

def save_cart(cart):
    session["cart"] = cart


# ---------- API Produits ----------
@app.route("/api/products", methods=["GET"])
def api_get_products():
    return jsonify(load_products())

@app.route("/api/products/<int:product_id>", methods=["GET"])
def api_get_product(product_id):
    for p in load_products():
        if p["id"] == product_id:
            return jsonify(p)
    return jsonify({"error": "Produit introuvable"}), 404


# ---------- API Panier ----------
@app.route("/api/cart", methods=["GET"])
def api_get_cart():
    return jsonify(get_cart())

@app.route("/api/cart", methods=["POST"])
def api_add_to_cart():
    data = request.get_json()
    if not data or "product_id" not in data or "quantity" not in data:
        return jsonify({"error": "Payload invalide"}), 400

    product_id = int(data["product_id"])
    quantity = int(data["quantity"])

    if quantity <= 0:
        return jsonify({"error": "Quantité invalide"}), 400

    products = load_products()
    product = next((p for p in products if p["id"] == product_id), None)

    if not product:
        return jsonify({"error": "Produit introuvable"}), 404

    if product["stock"] < quantity:
        return jsonify({"error": "Stock insuffisant"}), 400

    cart = get_cart()
    existing = next((item for item in cart if item["product_id"] == product_id), None)

    if existing:
        existing["quantity"] += quantity
    else:
        cart.append({
            "product_id": product_id,
            "name": product["name"],
            "price": product["price"],
            "quantity": quantity
        })

    save_cart(cart)
    return jsonify({"message": "Article ajouté", "cart": cart}), 201


@app.route("/api/cart/<int:product_id>", methods=["DELETE"])
def api_remove_from_cart(product_id):
    cart = [item for item in get_cart() if item["product_id"] != product_id]
    save_cart(cart)
    return jsonify({"message": "Article retiré", "cart": cart})

@app.route("/api/cart/clear", methods=["POST"])
def api_clear_cart():
    save_cart([])
    return jsonify({"message": "Panier vidé"})


# ---------- API Commandes ----------
@app.route("/api/orders", methods=["POST"])
def api_create_order():
    cart = get_cart()
    if not cart:
        return jsonify({"error": "Panier vide"}), 400

    data = request.get_json(silent=True) or {}
    customer_id = data.get("customer_id", "client_anonyme")
    customer_email = data.get("customer_email", "unknown@example.com")

    products = load_products()
    products_by_id = {p["id"]: p for p in products}

    # Vérification stocks
    for item in cart:
        pid = item["product_id"]
        qty = item["quantity"]
        if products_by_id[pid]["stock"] < qty:
            return jsonify({"error": "Stock insuffisant"}), 400

    # Mise à jour stock + total
    total_amount = 0.0
    for item in cart:
        pid = item["product_id"]
        qty = item["quantity"]
        products_by_id[pid]["stock"] -= qty
        total_amount += products_by_id[pid]["price"] * qty

    save_products(list(products_by_id.values()))

    # Création commande
    order_id = str(uuid.uuid4())
    order = {
        "order_id": order_id,
        "customer_id": customer_id,
        "customer_email": customer_email,
        "items": cart,
        "amount": round(total_amount, 2),
        "status": "VALIDATED",
        "created_at": datetime.utcnow().isoformat() + "Z"
    }

    orders = load_orders()
    orders.append(order)
    save_orders(orders)

    save_cart([])

    # ---------- Envoi Kafka ----------
    event = {
        "event_type": "commande_validée",
        "order_id": order_id,
        "customer_id": customer_id,
        "customer_email": customer_email,
        "items": cart,
        "amount": round(total_amount, 2),
        "created_at": order["created_at"]
    }

    if kafka_producer:
        try:
            kafka_producer.send("orders", event)
            kafka_producer.flush()
            print("[KAFKA] Événement envoyé :", event)
        except Exception as e:
            print("[KAFKA] Erreur envoi Kafka:", e)
    else:
        print("[KAFKA] Producer non initialisé, event non envoyé")

    print("[EVENT] Commande validée:", order_id, "montant:", total_amount)

    return jsonify({"message": "Commande validée", "order": order}), 201


@app.route("/api/orders", methods=["GET"])
def api_list_orders():
    return jsonify(load_orders())


# ---------- Santé ----------
@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify({"status": "ok"})


# ---------- Lancement local ----------
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
