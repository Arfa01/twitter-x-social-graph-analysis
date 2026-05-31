// 1) Confirm import size
MATCH (u:User) RETURN count(u) AS users;
MATCH ()-[r:FOLLOWS]->() RETURN count(r) AS follows_edges;

// 2) Top influencers by GraphX PageRank and in-degree
MATCH (u:User)
RETURN u.id AS user, u.pagerank AS pagerank, u.inDegree AS followers, u.community AS community, u.sentiment AS sentiment
ORDER BY pagerank DESC
LIMIT 20;

// 3) Largest communities detected by GraphX Label Propagation
MATCH (u:User)
RETURN u.community AS community, count(*) AS size, avg(u.sentiment) AS avg_sentiment
ORDER BY size DESC
LIMIT 10;

// 4) Positive/negative sentiment after propagation
MATCH (u:User)
RETURN u.id AS user, u.sentiment AS sentiment, u.pagerank AS pagerank, u.community AS community
ORDER BY sentiment DESC
LIMIT 10;

MATCH (u:User)
RETURN u.id AS user, u.sentiment AS sentiment, u.pagerank AS pagerank, u.community AS community
ORDER BY sentiment ASC
LIMIT 10;

// 5) Graph visualization in Neo4j Browser
MATCH p=(u:User)-[:FOLLOWS]->(v:User)
RETURN p
LIMIT 100;

// 6) Optional: verify that the GDS plugin is installed
CALL gds.list()
YIELD name, tier
RETURN name, tier
ORDER BY name
LIMIT 25;
