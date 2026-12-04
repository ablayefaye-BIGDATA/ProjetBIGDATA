#!/usr/bin/env bash
# Affiche l'etat de la plateforme en moins de 2 minutes.
set -u
echo "=== DataPulse - verification $(date -u +%FT%TZ) ==="

echo "--- 1. Services actifs ---"
docker compose ps

echo "--- 2. Dernier message Kafka ---"
echo "TODO : lire le dernier message du topic (kafka-console-consumer --max-messages 1)"

echo "--- 3. Lignes par zone (bronze / silver / gold) ---"
echo "TODO : SELECT COUNT(*) via Spark SQL sur chaque zone"

echo "--- 4. Dernier run Airflow ---"
echo "TODO : airflow dags list-runs -d <dag_id> | head"

echo "--- 5. Fraicheur de la restitution ---"
echo "TODO : date du document le plus recent dans MongoDB"
