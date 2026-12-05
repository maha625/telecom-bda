#!/bin/bash
for t in cdr-events network-alerts billing-events; do
  docker exec kafka kafka-topics --create --if-not-exists \
    --bootstrap-server kafka:29092 --topic $t \
    --partitions 3 --replication-factor 1
done
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092