from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, desc

# =========================
# Spark Session
# =========================
spark = SparkSession.builder \
    .appName("ShopNow Spark Analytics") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

# =========================
# Lecture HDFS (events)
# =========================
df = spark.read.json("hdfs://namenode:8020/shopnow/stream/events.jsonl")

print("===== 5 LIGNES =====")
df.show(5, truncate=False)

# =========================
# COMMANDES VALIDÉES
# =========================
orders = df.filter(col("event.event") == "commande_validée")

print("===== COMMANDES VALIDÉES =====")
orders.show()

# CA = qty * prix (si prix ajouté plus tard)
# Ici simplifié : CA = nombre de commandes
ca = orders.groupBy("event.product_id") \
           .agg(count("*").alias("nombre_commandes")) \
           .orderBy(desc("nombre_commandes"))

print("===== TOP PRODUITS =====")
ca.show()

# =========================
# STOCK FAIBLE
# =========================
low_stock = df.filter(col("event.event") == "stock_faible")

print("===== STOCK FAIBLE =====")
low_stock.show()

spark.stop()
