#!/bin/bash

echo "? Ожидание запуска Kafka..."
sleep 10

echo "?? Создание топиков Kafka..."

docker exec kafka kafka-topics --create \
    --topic input-data \
    --bootstrap-server localhost:9092 \
    --partitions 1 \
    --replication-factor 1 \
    --if-not-exists

docker exec kafka kafka-topics --create \
    --topic output-data \
    --bootstrap-server localhost:9092 \
    --partitions 1 \
    --replication-factor 1 \
    --if-not-exists

echo "? Топики созданы!"
echo "?? Список топиков:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092