# Twitter/X Social Graph Analysis Lab

## Project Summary

This project implements an end-to-end distributed graph analytics pipeline for analyzing Twitter/X follower relationships. The system streams graph edges through Apache Kafka, cleans and validates the data using Apache Flink, performs graph analytics using Apache Spark GraphX, and stores the final analytics results in Neo4j for querying and visualization.

The project computes influencer rankings using PageRank and in-degree, detects communities using Label Propagation, and demonstrates sentiment propagation using seed sentiment scores. A sampled subset of the MPI-SWS Twitter graph was used locally to process approximately 82,000 users and 100,000 relationships.


End-to-end pipeline:

```text
Twitter MPI-SWS edge file
        ↓
Kafka topic: twitter_edges
        ↓
Apache Flink: clean + validate + deduplicate edge stream
        ↓
Apache Spark GraphX: PageRank, Label Propagation, sentiment propagation
        ↓
Neo4j: store users, relationships, analytics properties, visualize graph
```

## What this project computes

1. **Influencer ranking**: GraphX PageRank plus in-degree. Input edge direction is `follower_id -> followed_id`, so a user followed by many important users gets a high PageRank.
2. **Community detection**: GraphX Label Propagation on an undirected view of the follow graph.
3. **Sentiment propagation**: seed sentiment scores are propagated in the influence direction `followed_user -> follower_user`.

Important: the Twitter MPI-SWS follow-link graph does not include tweet text. This project therefore uses `data/sentiment_seeds.tsv` as the sentiment source. For a stronger report, replace that file with sentiment scores produced from tweets or another sentiment dataset.

## Requirements

- Docker Desktop or Docker Engine with Docker Compose
- Python 3.10+
- Internet access during first build, because Docker and Maven download images/dependencies
- Recommended local resources: 8 GB RAM minimum, 12+ GB free disk

The sample data runs on a laptop. The full MPI-SWS graph has billions of edges, so run a sampled subset locally unless your lab provides a real cluster/HDFS setup.

## Quick start

```bash
unzip twitter-x-social-graph-lab.zip
cd twitter-x-social-graph-lab
chmod +x scripts/*.sh producer/*.py neo4j/*.py
./scripts/run_pipeline.sh
```

After it completes:

- Flink dashboard: http://localhost:8081
- Neo4j Browser: http://localhost:7474
- Neo4j username/password: `neo4j` / `labpassword`

Run Neo4j queries from `neo4j/cypher_queries.cypher`.

## Manual run instructions

### 1. Build the JAR files

```bash
./scripts/build_jars.sh
```

This creates:

```text
jars/twitter-flink-cleaner-1.0.0.jar
jars/twitter-graphx-analytics-1.0.0.jar
```

### 2. Start Kafka, Flink, and Neo4j

```bash
docker compose up -d kafka flink-jobmanager flink-taskmanager neo4j
```

Check running containers:

```bash
docker compose ps
```

### 3. Create the Kafka topic

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic twitter_edges \
  --partitions 1 \
  --replication-factor 1
```

### 4. Create Python environment and install libraries

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt -r neo4j/requirements.txt
```

On Windows, use WSL or Git Bash. In PowerShell, activation is usually:

```powershell
.venv\Scripts\Activate.ps1
```

### 5. Produce edges to Kafka

```bash
python producer/produce_edges.py \
  --input data/sample_edges.tsv \
  --bootstrap localhost:9092 \
  --topic twitter_edges
```

Verify messages:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 \
  --topic twitter_edges \
  --from-beginning \
  --max-messages 5
```

### 6. Run the Flink cleaning job

```bash
mkdir -p data/processed
rm -f data/processed/edges_clean.tsv

docker compose exec flink-jobmanager flink run \
  /jars/twitter-flink-cleaner-1.0.0.jar \
  --bootstrap kafka:19092 \
  --topic twitter_edges \
  --output file:///data/processed/edges_clean.tsv
```

Verify cleaned edges:

```bash
head -20 data/processed/edges_clean.tsv
wc -l data/processed/edges_clean.tsv
```

Open http://localhost:8081 and screenshot the completed Flink job.

### 7. Run Spark GraphX analytics

```bash
rm -rf data/results

docker run --rm \
  -v "$PWD/data:/data" \
  -v "$PWD/jars:/jars" \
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
```

Inspect outputs:

```bash
cat data/results/summary/part-*
cat data/results/influencers/part-*
cat data/results/communities/part-*
cat data/results/sentiment_positive/part-*
cat data/results/sentiment_negative/part-*
```

Output folders:

```text
data/results/nodes/                 user properties for Neo4j
/data/results/edges/                clean edges for Neo4j
/data/results/influencers/          top PageRank users
/data/results/communities/          community sizes
/data/results/sentiment_positive/   most positive users after propagation
/data/results/sentiment_negative/   most negative users after propagation
/data/results/summary/              run metadata
```

### 8. Load analytics results into Neo4j

```bash
python neo4j/import_results.py \
  --uri bolt://localhost:7687 \
  --user neo4j \
  --password labpassword \
  --results data/results \
  --clear
```

Open http://localhost:7474 and run:

```cypher
MATCH (u:User)
RETURN u.id AS user, u.pagerank AS pagerank, u.inDegree AS followers, u.community AS community, u.sentiment AS sentiment
ORDER BY pagerank DESC
LIMIT 20;
```

For graph view:

```cypher
MATCH p=(u:User)-[:FOLLOWS]->(v:User)
RETURN p
LIMIT 100;
```

## Running with the real MPI-SWS dataset

The real dataset is too large for most laptops, so first create a subset.

### If your downloaded file is a gzipped MPI-SWS edge list

```bash
python scripts/sample_edges.py \
  --input /path/to/twitter_links.gz \
  --output data/mpi_edges_100k.tsv \
  --limit 100000

./scripts/run_pipeline.sh data/mpi_edges_100k.tsv
```

### If your source format is `followed_user<TAB>follower_user`

Some mirrors use the reverse column order. Use `--reverse` so the project still stores `follower_id<TAB>followed_id`:

```bash
python scripts/sample_edges.py \
  --input /path/to/twitter_rv.zip \
  --output data/twitter_edges_100k.tsv \
  --limit 100000 \
  --reverse
```

## Screenshot list for submission

See `scripts/screenshots_checklist.md`. Minimum recommended screenshots:

1. Kafka topic messages from console consumer.
2. Flink dashboard showing completed `Twitter/X Kafka Edge Cleaner` job.
3. `data/processed/edges_clean.tsv` terminal output.
4. Spark GraphX summary and top influencer terminal output.
5. Neo4j table query for top influencers.
6. Neo4j graph visualization showing `(:User)-[:FOLLOWS]->(:User)` relationships.

## Troubleshooting

### Port already in use

Kafka uses 9092, Flink uses 8081, Neo4j uses 7474 and 7687. Stop conflicting services or edit `docker-compose.yml` port mappings.

### Maven build fails

Run again after checking your internet connection:

```bash
./scripts/build_jars.sh
```

### Spark output files are owned by root on Linux

Run:

```bash
sudo chown -R "$USER":"$USER" data jars
```

### Neo4j takes time to start

Check logs:

```bash
docker compose logs neo4j
```

Then retry:

```bash
python neo4j/import_results.py --results data/results --clear
```

### Clean everything and restart

```bash
./scripts/clean.sh
./scripts/run_pipeline.sh
```

## Rubric mapping

- Kafka ingestion: `producer/produce_edges.py`, Kafka topic `twitter_edges`.
- Flink stream processing: `flink/src/main/java/lab/twitter/FlinkEdgeCleaner.java`.
- GraphX analytics: `spark/src/main/scala/lab/twitter/GraphAnalytics.scala`.
- Neo4j graph storage/visualization: `neo4j/import_results.py`, `neo4j/cypher_queries.cypher`.
- Community detection: GraphX Label Propagation output in `data/results/communities` and node property `community`.
- Influencer ranking: GraphX PageRank/in-degree output in `data/results/influencers` and Neo4j properties.
- Sentiment propagation: seed file `data/sentiment_seeds.tsv`, propagated output in node property `sentiment`.
