# Screenshot checklist for submission

Take screenshots after running `./scripts/run_pipeline.sh`.

1. **Kafka ingestion proof**
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server kafka:19092 \
     --topic twitter_edges \
     --from-beginning \
     --max-messages 5
   ```
   Screenshot the 5 edge messages.

2. **Flink job proof**
   Open http://localhost:8081 and screenshot the completed job named `Twitter/X Kafka Edge Cleaner`.

3. **Cleaned edge output proof**
   ```bash
   head -20 data/processed/edges_clean.tsv
   wc -l data/processed/edges_clean.tsv
   ```
   Screenshot the terminal.

4. **Spark GraphX results proof**
   ```bash
   cat data/results/summary/part-*
   cat data/results/influencers/part-*
   cat data/results/communities/part-*
   ```
   Screenshot the terminal.

5. **Neo4j query proof**
   Open http://localhost:7474, log in with `neo4j` / `labpassword`, and run:
   ```cypher
   MATCH (u:User)
   RETURN u.id AS user, u.pagerank AS pagerank, u.inDegree AS followers, u.community AS community, u.sentiment AS sentiment
   ORDER BY pagerank DESC
   LIMIT 20;
   ```
   Screenshot the result table.

6. **Neo4j graph visualization proof**
   Run:
   ```cypher
   MATCH p=(u:User)-[:FOLLOWS]->(v:User)
   RETURN p
   LIMIT 100;
   ```
   Switch to graph view and screenshot it.
