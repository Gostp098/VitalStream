# Conteneur ponctuel : crée/aligne les topics Kafka au démarrage de la pile.
FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.6.1 pyyaml==6.0.2
WORKDIR /app
# Le script et la configuration sont montés en lecture seule par Compose.
CMD ["python", "/app/scripts/create_topics.py"]
