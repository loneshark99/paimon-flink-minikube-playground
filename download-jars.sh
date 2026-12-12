#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "${SCRIPT_DIR}/lib" "${SCRIPT_DIR}/jdbc"

echo "Downloading Flink 1.20 + Apache Paimon 2.1.1 runtime JARs..."
curl -fL "https://repo1.maven.org/maven2/org/apache/paimon/paimon-flink-1.20/2.1.1/paimon-flink-1.20-2.1.1.jar" \
  -o "${SCRIPT_DIR}/lib/paimon-flink-1.20-2.1.1.jar"
curl -fL "https://repo1.maven.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar" \
  -o "${SCRIPT_DIR}/lib/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar"

echo "Downloading Flink 1.20.3 JDBC Driver + SLF4J JARs (for DBeaver / DataGrip)..."
curl -fL "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/1.20.3/flink-sql-jdbc-driver-bundle-1.20.3.jar" \
  -o "${SCRIPT_DIR}/jdbc/flink-sql-jdbc-driver-bundle-1.20.3.jar"
curl -fL "https://repo1.maven.org/maven2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar" \
  -o "${SCRIPT_DIR}/jdbc/slf4j-api-1.7.36.jar"
curl -fL "https://repo1.maven.org/maven2/org/slf4j/slf4j-simple/1.7.36/slf4j-simple-1.7.36.jar" \
  -o "${SCRIPT_DIR}/jdbc/slf4j-simple-1.7.36.jar"

echo "Done! JARs downloaded to lib/ and jdbc/."
