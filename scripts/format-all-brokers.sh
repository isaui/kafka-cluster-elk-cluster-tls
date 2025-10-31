#!/bin/bash
set -e

echo "============================================================"
echo "KRaft Storage Formatter - Init Container"
echo "Formatting all broker volumes with SCRAM credentials"
echo "============================================================"

# CLUSTER_ID is now set via environment variable from .env file
if [ -z "$CLUSTER_ID" ]; then
  echo "ERROR: CLUSTER_ID environment variable is not set!"
  echo "Please set CLUSTER_ID in your .env file"
  exit 1
fi

echo "Cluster ID: $CLUSTER_ID"
echo "Kafka User Password: ${KAFKA_INTERNODE_PASSWORD:0:5}***" # Show first 5 chars only
echo ""

# Format Broker 1
echo "============================================================"
echo "Formatting Broker 1 Storage..."
echo "============================================================"

cat > /tmp/format-server.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:19093,2@localhost:19193,3@localhost:19293
listeners=BROKER://localhost:29092,CONTROLLER://localhost:19093
advertised.listeners=BROKER://localhost:29092
inter.broker.listener.name=BROKER
controller.listener.names=CONTROLLER
listener.security.protocol.map=BROKER:SASL_SSL,CONTROLLER:SASL_SSL
sasl.enabled.mechanisms=SCRAM-SHA-256,PLAIN
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
sasl.mechanism.controller.protocol=PLAIN
log.dirs=/var/lib/kafka/broker-1-data
EOF

kafka-storage format \
  --cluster-id="$CLUSTER_ID" \
  --config=/tmp/format-server.properties \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 1 formatted successfully!"
echo ""

# Format Broker 2
echo "============================================================"
echo "Formatting Broker 2 Storage..."
echo "============================================================"

cat > /tmp/format-server.properties <<EOF
process.roles=broker,controller
node.id=2
controller.quorum.voters=1@localhost:19093,2@localhost:19193,3@localhost:19293
listeners=BROKER://localhost:29192,CONTROLLER://localhost:19193
advertised.listeners=BROKER://localhost:29192
inter.broker.listener.name=BROKER
controller.listener.names=CONTROLLER
listener.security.protocol.map=BROKER:SASL_SSL,CONTROLLER:SASL_SSL
sasl.enabled.mechanisms=SCRAM-SHA-256,PLAIN
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
sasl.mechanism.controller.protocol=PLAIN
log.dirs=/var/lib/kafka/broker-2-data
EOF

kafka-storage format \
  --cluster-id="$CLUSTER_ID" \
  --config=/tmp/format-server.properties \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 2 formatted successfully!"
echo ""

# Format Broker 3
echo "============================================================"
echo "Formatting Broker 3 Storage..."
echo "============================================================"

cat > /tmp/format-server.properties <<EOF
process.roles=broker,controller
node.id=3
controller.quorum.voters=1@localhost:19093,2@localhost:19193,3@localhost:19293
listeners=BROKER://localhost:29292,CONTROLLER://localhost:19293
advertised.listeners=BROKER://localhost:29292
inter.broker.listener.name=BROKER
controller.listener.names=CONTROLLER
listener.security.protocol.map=BROKER:SASL_SSL,CONTROLLER:SASL_SSL
sasl.enabled.mechanisms=SCRAM-SHA-256,PLAIN
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
sasl.mechanism.controller.protocol=PLAIN
log.dirs=/var/lib/kafka/broker-3-data
EOF

kafka-storage format \
  --cluster-id="$CLUSTER_ID" \
  --config=/tmp/format-server.properties \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 3 formatted successfully!"
echo ""
echo "============================================================"
echo "✅ ALL BROKERS FORMATTED WITH SCRAM CREDENTIALS!"
echo "============================================================"
