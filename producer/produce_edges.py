#!/usr/bin/env python3
"""Produce Twitter follow edges to Kafka.

Messages are TSV strings: follower_id<TAB>followed_id.
This matches the MPI-SWS convention where the first user follows the second user.
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path
from typing import Iterable, Optional, Tuple

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable

EDGE_RE = re.compile(r"^\s*(\d+)\s+(\d+)\s*$")


def parse_edge(line: str, reverse: bool = False) -> Optional[Tuple[str, str]]:
    stripped = line.strip()
    if not stripped or stripped.startswith("#") or stripped.startswith("%"):
        return None
    match = EDGE_RE.match(stripped.replace(",", "\t"))
    if not match:
        return None
    a, b = match.group(1), match.group(2)
    if a == b:
        return None
    return (b, a) if reverse else (a, b)


def iter_edges(path: Path, max_records: int, reverse: bool) -> Iterable[Tuple[str, str]]:
    emitted = 0
    with path.open("r", encoding="utf-8", errors="ignore") as fh:
        for line in fh:
            parsed = parse_edge(line, reverse=reverse)
            if parsed is None:
                continue
            yield parsed
            emitted += 1
            if max_records > 0 and emitted >= max_records:
                break


def wait_for_kafka(bootstrap: str, attempts: int = 30, pause: float = 2.0) -> None:
    for attempt in range(1, attempts + 1):
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="twitter-edge-producer-admin")
            admin.close()
            return
        except NoBrokersAvailable:
            if attempt == attempts:
                raise
            time.sleep(pause)


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="twitter-edge-producer-admin")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Send Twitter/X graph edges to Kafka as TSV messages.")
    parser.add_argument("--input", default="data/sample_edges.tsv", help="Path to TSV edge file.")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap server.")
    parser.add_argument("--topic", default="twitter_edges", help="Kafka topic name.")
    parser.add_argument("--partitions", type=int, default=1, help="Topic partitions when creating topic.")
    parser.add_argument("--max-records", type=int, default=0, help="0 means produce all valid edges.")
    parser.add_argument("--sleep-ms", type=int, default=0, help="Optional delay between messages for demos.")
    parser.add_argument(
        "--reverse",
        action="store_true",
        help="Use only if your file is followed_user<TAB>follower_user instead of follower<TAB>followed.",
    )
    args = parser.parse_args()

    input_path = Path(args.input)
    if not input_path.exists():
        print(f"Input file not found: {input_path}", file=sys.stderr)
        return 2

    wait_for_kafka(args.bootstrap)
    ensure_topic(args.bootstrap, args.topic, args.partitions)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda v: v.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        linger_ms=10,
        retries=5,
    )

    count = 0
    for src, dst in iter_edges(input_path, args.max_records, args.reverse):
        message = f"{src}\t{dst}"
        producer.send(args.topic, key=src, value=message)
        count += 1
        if args.sleep_ms > 0:
            time.sleep(args.sleep_ms / 1000.0)

    producer.flush()
    producer.close()
    print(f"Produced {count} edge messages to topic '{args.topic}' at {args.bootstrap}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
