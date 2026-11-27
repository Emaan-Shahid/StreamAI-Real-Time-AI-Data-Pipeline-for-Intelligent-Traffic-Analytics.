#!/usr/bin/env bash
# Installs and starts Java 17, Kafka (KRaft mode) and PostgreSQL inside a Colab VM.
set -e
cd "$(dirname "$0")/.."

KAFKA_VERSION="3.7.0"
KAFKA_DIR="/content/kafka"

echo ">>> Installing Java and PostgreSQL"
apt-get update -qq
apt-get install -y -qq openjdk-17-jdk-headless postgresql postgresql-contrib > /dev/null
update-alternatives --set java /usr/lib/jvm/java-17-openjdk-amd64/bin/java

echo ">>> Installing Kafka ${KAFKA_VERSION}"
if [ ! -d "$KAFKA_DIR" ]; then
  wget -q "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz" -O /tmp/kafka.tgz
  tar -xzf /tmp/kafka.tgz -C /content
  mv "/content/kafka_2.13-${KAFKA_VERSION}" "$KAFKA_DIR"
fi

echo ">>> Starting Kafka (KRaft, no Zookeeper)"
export KAFKA_HEAP_OPTS="-Xmx512m -Xms512m"
CLUSTER_ID=$("$KAFKA_DIR/bin/kafka-storage.sh" random-uuid)
"$KAFKA_DIR/bin/kafka-storage.sh" format --ignore-formatted -t "$CLUSTER_ID" \
  -c "$KAFKA_DIR/config/kraft/server.properties" > /dev/null
nohup "$KAFKA_DIR/bin/kafka-server-start.sh" "$KAFKA_DIR/config/kraft/server.properties" \
  > /content/kafka.log 2>&1 &
sleep 15

"$KAFKA_DIR/bin/kafka-topics.sh" --create --if-not-exists --topic traffic-events \
  --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092

echo ">>> Starting PostgreSQL"
service postgresql start
sleep 3
su postgres -c "psql -c \"ALTER USER postgres PASSWORD 'postgres';\""
su postgres -c "psql -tc \"SELECT 1 FROM pg_database WHERE datname='streamai'\" | grep -q 1 || psql -c 'CREATE DATABASE streamai'"
PGPASSWORD=postgres psql -h localhost -U postgres -d streamai -f database/schema.sql

echo ">>> Setup complete"