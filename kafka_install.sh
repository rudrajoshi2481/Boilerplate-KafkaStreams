#!/usr/bin/env bash
set -e

# 1. Install Java (required to run Kafka)
apt-get install -y default-jre-headless

# 2. Download Kafka 3.7.0 (KRaft mode - no Zookeeper needed)
curl -L "https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz" -o /tmp/kafka.tgz
tar -xzf /tmp/kafka.tgz -C /tmp

# 3. Format storage with a random cluster ID (KRaft requires this once)
KAFKA_DIR=/tmp/kafka_2.13-3.7.0
CLUSTER_ID=$($KAFKA_DIR/bin/kafka-storage.sh random-uuid)
$KAFKA_DIR/bin/kafka-storage.sh format -t "$CLUSTER_ID" -c $KAFKA_DIR/config/kraft/server.properties

# 4. Start Kafka broker in background
$KAFKA_DIR/bin/kafka-server-start.sh $KAFKA_DIR/config/kraft/server.properties &
sleep 5
echo "Kafka broker started on localhost:9092"

# 5. Create topics with 3 partitions (one per worker)
$KAFKA_DIR/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sample-needs-processing --partitions 3 --replication-factor 1 --if-not-exists
$KAFKA_DIR/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sample-done           --partitions 3 --replication-factor 1 --if-not-exists
$KAFKA_DIR/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sample-crashed        --partitions 3 --replication-factor 1 --if-not-exists

echo "Topics created:"
$KAFKA_DIR/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# 6. Install Python client
pip install confluent-kafka
