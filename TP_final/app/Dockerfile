FROM python:3.10-slim

WORKDIR /app

# Installer les libs nécessaires
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*

# Installer dépendances Python
RUN pip install kafka-python pyhdfs pyspark

# Copier les scripts du pipeline
COPY producer.py consumer.py stream_kafka_to_hdfs.py interaction_hdfs.py spark_project.py /app/

# garder le conteneur actif
CMD ["tail", "-f", "/dev/null"]
