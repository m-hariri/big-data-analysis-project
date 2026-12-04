#!/usr/bin/env bash
set -e
K="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$K --delete --topic raw-tx-stream 2>/dev/null || true
sleep 3
$K --create --topic raw-tx-stream --partitions 1 --replication-factor 1
$K --describe --topic raw-tx-stream