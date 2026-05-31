#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

EDGE_FILE="${1:-data/sample_edges.tsv}"
TOPIC="twitter_edges"

mkdir -p data/processed data/results jars

if [ ! -f jars/twitter-flink-cleaner-1.0.0.jar ] || [ ! -f jars/twitter-graphx-analytics-1.0.0.jar ]; then
  "$ROOT/scripts/build_jars.sh"
fi

echo "Starting Kafka, Flink, and Neo4j..."
docker compose up -d kafka flink-jobmanager flink-taskmanager neo4j

echo "Waiting for Kafka broker..."
until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list >/dev/null 2>&1; do
  sleep 2
done

echo "Waiting for Flink cluster..."
until docker compose exec -T flink-jobmanager flink list >/dev/null 2>&1; do
  sleep 2
done

echo "Creating Kafka topic if needed..."
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions 1 \
  --replication-factor 1

echo "Preparing Python virtual environment..."
python3 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
pip install -q -r producer/requirements.txt -r neo4j/requirements.txt

echo "Producing edges from $EDGE_FILE to Kafka..."
python producer/produce_edges.py --input "$EDGE_FILE" --bootstrap localhost:9092 --topic "$TOPIC"

echo "Running bounded Flink cleaner job..."
rm -f data/processed/edges_clean.tsv
docker compose exec -T flink-jobmanager flink run \
  /jars/twitter-flink-cleaner-1.0.0.jar \
  --bootstrap kafka:19092 \
  --topic "$TOPIC" \
  --output file:///data/processed/edges_clean.tsv

echo "Running Spark GraphX analytics..."
rm -rf data/results
docker run --rm \
  -v "$ROOT/data:/data" \
  -v "$ROOT/jars:/jars" \
  apache/spark:3.5.8-scala2.12-java17-ubuntu \
  /opt/spark/bin/spark-submit \
  --class lab.twitter.GraphAnalytics \
  --master local[*] \
  /jars/twitter-graphx-analytics-1.0.0.jar \
  --edges /data/processed/edges_clean.tsv \
  --sentiment /data/sentiment_seeds.tsv \
  --out /data/results \
  --community-iters 8 \
  --sentiment-iters 10 \
  --top-k 20

echo "Loading results into Neo4j..."
python neo4j/import_results.py --uri bolt://localhost:7687 --user neo4j --password labpassword --results data/results --clear

echo "Done. Open Neo4j Browser at http://localhost:7474 and Flink UI at http://localhost:8081"
