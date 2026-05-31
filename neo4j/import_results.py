#!/usr/bin/env python3

import argparse
import csv
from pathlib import Path
from typing import Dict, Iterable, List

from neo4j import GraphDatabase


def parse_args():
    parser = argparse.ArgumentParser(description="Import GraphX results into Neo4j")

    parser.add_argument("--uri", required=True, help="Neo4j Bolt URI, e.g. bolt://localhost:7687")
    parser.add_argument("--user", required=True, help="Neo4j username")
    parser.add_argument("--password", required=True, help="Neo4j password")
    parser.add_argument("--results", required=True, help="Path to Spark results directory")
    parser.add_argument("--batch-size", type=int, default=500, help="Neo4j import batch size")
    parser.add_argument("--clear", action="store_true", help="Clear existing User/FOLLOWS data first")

    return parser.parse_args()


def chunks(items: Iterable[Dict], batch_size: int):
    batch = []
    for item in items:
        batch.append(item)
        if len(batch) >= batch_size:
            yield batch
            batch = []

    if batch:
        yield batch


def read_part_files(directory: Path, fieldnames: List[str]):
    if not directory.exists():
        print(f"WARNING: directory not found: {directory}")
        return

    part_files = sorted(directory.glob("part-*"))

    if not part_files:
        print(f"WARNING: no part-* files found in {directory}")
        return

    for path in part_files:
        if path.is_dir():
            continue

        with path.open("r", encoding="utf-8") as file:
            reader = csv.DictReader(file, delimiter="\t", fieldnames=fieldnames)

            for row in reader:
                if row and any(value not in (None, "") for value in row.values()):
                    yield row


def safe_int(value, default=0):
    try:
        return int(float(value))
    except Exception:
        return default


def safe_float(value, default=0.0):
    try:
        return float(value)
    except Exception:
        return default


def to_node(row: Dict):
    return {
        "id": safe_int(row.get("user_id")),
        "pagerank": safe_float(row.get("pagerank")),
        "inDegree": safe_int(row.get("in_degree")),
        "outDegree": safe_int(row.get("out_degree")),
        "community": safe_int(row.get("community")),
        "sentiment": safe_float(row.get("sentiment")),
    }


def to_edge(row: Dict):
    return {
        "src": safe_int(row.get("src")),
        "dst": safe_int(row.get("dst")),
    }


def clear_database(tx):
    tx.run("""
        MATCH ()-[r:FOLLOWS]->()
        DELETE r
    """)

    tx.run("""
        MATCH (u:User)
        DELETE u
    """)


def create_constraints(tx):
    tx.run("""
        CREATE CONSTRAINT user_id_unique IF NOT EXISTS
        FOR (u:User)
        REQUIRE u.id IS UNIQUE
    """)


def import_nodes(tx, batch):
    tx.run("""
        UNWIND $batch AS row
        MERGE (u:User {id: row.id})
        SET u.pagerank = row.pagerank,
            u.inDegree = row.inDegree,
            u.outDegree = row.outDegree,
            u.community = row.community,
            u.sentiment = row.sentiment
    """, batch=batch)


def import_edges(tx, batch):
    tx.run("""
        UNWIND $batch AS row
        MATCH (src:User {id: row.src})
        MATCH (dst:User {id: row.dst})
        MERGE (src)-[:FOLLOWS]->(dst)
    """, batch=batch)


def print_summary(tx):
    result = tx.run("""
        MATCH (u:User)
        WITH count(u) AS users
        MATCH ()-[r:FOLLOWS]->()
        RETURN users, count(r) AS follows
    """)

    record = result.single()

    if record:
        print(f"Neo4j import summary:")
        print(f"Users: {record['users']}")
        print(f"FOLLOWS relationships: {record['follows']}")


def main():
    args = parse_args()

    results_dir = Path(args.results)

    nodes_dir = results_dir / "nodes"
    edges_dir = results_dir / "edges"

    driver = GraphDatabase.driver(args.uri, auth=(args.user, args.password))

    node_fields = [
        "user_id",
        "pagerank",
        "in_degree",
        "out_degree",
        "community",
        "sentiment",
    ]

    edge_fields = [
        "src",
        "dst",
    ]

    try:
        with driver.session() as session:
            if args.clear:
                print("Clearing old User/FOLLOWS data...")
                session.execute_write(clear_database)

            print("Creating Neo4j constraints...")
            session.execute_write(create_constraints)

            print("Importing users...")
            node_count = 0

            node_iter = (to_node(row) for row in read_part_files(nodes_dir, node_fields))

            for batch in chunks(node_iter, args.batch_size):
                session.execute_write(import_nodes, batch)
                node_count += len(batch)

            print(f"Imported {node_count} users.")

            print("Importing FOLLOWS relationships...")
            edge_count = 0

            edge_iter = (to_edge(row) for row in read_part_files(edges_dir, edge_fields))

            for batch in chunks(edge_iter, args.batch_size):
                session.execute_write(import_edges, batch)
                edge_count += len(batch)

            print(f"Imported {edge_count} FOLLOWS relationships.")

            session.execute_read(print_summary)

    finally:
        driver.close()

    print("Neo4j import complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
