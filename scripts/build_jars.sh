#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p jars

echo "Building Flink cleaner JAR..."
docker run --rm \
  -v "$ROOT/flink:/app" \
  -v "$ROOT/jars:/jars" \
  -w /app \
  maven:3.9-eclipse-temurin-11 \
  bash -lc "mvn -q -DskipTests clean package && cp target/twitter-flink-cleaner-1.0.0.jar /jars/"

echo "Building Spark GraphX analytics JAR..."
docker run --rm \
  -v "$ROOT/spark:/app" \
  -v "$ROOT/jars:/jars" \
  -w /app \
  maven:3.9-eclipse-temurin-17 \
  bash -lc "mvn -q -DskipTests clean package && cp target/twitter-graphx-analytics-1.0.0.jar /jars/"

echo "JARs are in $ROOT/jars"
