#!/bin/bash
set -e

echo "============================================================"
echo "Bootstrapping SCRAM credentials for KRaft mode"
echo "============================================================"

# Generate a cluster ID (you can also use a fixed one)
CLUSTER_ID="MkU3OEVBNTcwNTJENDM2Qk"

echo "Using Cluster ID: $CLUSTER_ID"
echo ""

# Create temporary server.properties for kafka-storage command
# Note: Cannot use SASL during format because SCRAM credentials don't exist yet
# Using SSL (not SASL_SSL) for controller listener during format
cat > /tmp/server.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@kafka-broker-1:19093,2@kafka-broker-2:19193,3@kafka-broker-3:19293
listeners=INTERNAL://kafka-broker-1:29092,EXTERNAL://0.0.0.0:9093,CONTROLLER://kafka-broker-1:19093
advertised.listeners=INTERNAL://kafka-broker-1:29092,EXTERNAL://localhost:9093
listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
log.dirs=/var/lib/kafka/data-1

# SSL configuration
ssl.keystore.location=/etc/kafka/secrets/kafka-broker-1.keystore.p12
ssl.keystore.password=${KAFKA_SSL_PASSWORD}
ssl.keystore.type=PKCS12
ssl.key.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=

# Controller SSL config (no client auth)
listener.name.controller.ssl.client.auth=none
EOF

echo "============================================================"
echo "Formatting storage for Broker 1 with SCRAM credentials"
echo "============================================================"

# Format storage for broker 1 with all SCRAM users
kafka-storage format \
  --config /tmp/server.properties \
  --cluster-id $CLUSTER_ID \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 1 storage formatted with SCRAM credentials"
echo ""

# Update node.id and log.dirs for broker 2
cat > /tmp/server.properties <<EOF
process.roles=broker,controller
node.id=2
controller.quorum.voters=1@kafka-broker-1:19093,2@kafka-broker-2:19193,3@kafka-broker-3:19293
listeners=INTERNAL://kafka-broker-2:29192,EXTERNAL://0.0.0.0:9193,CONTROLLER://kafka-broker-2:19193
advertised.listeners=INTERNAL://kafka-broker-2:29192,EXTERNAL://localhost:9193
listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
log.dirs=/var/lib/kafka/data-2

# SSL configuration
ssl.keystore.location=/etc/kafka/secrets/kafka-broker-2.keystore.p12
ssl.keystore.password=${KAFKA_SSL_PASSWORD}
ssl.keystore.type=PKCS12
ssl.key.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-2.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=

# Controller SSL config (no client auth)
listener.name.controller.ssl.client.auth=none
EOF

echo "============================================================"
echo "Formatting storage for Broker 2 with SCRAM credentials"
echo "============================================================"

kafka-storage format \
  --config /tmp/server.properties \
  --cluster-id $CLUSTER_ID \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 2 storage formatted with SCRAM credentials"
echo ""

# Update node.id and log.dirs for broker 3
cat > /tmp/server.properties <<EOF
process.roles=broker,controller
node.id=3
controller.quorum.voters=1@kafka-broker-1:19093,2@kafka-broker-2:19193,3@kafka-broker-3:19293
listeners=INTERNAL://kafka-broker-3:29292,EXTERNAL://0.0.0.0:9293,CONTROLLER://kafka-broker-3:19293
advertised.listeners=INTERNAL://kafka-broker-3:29292,EXTERNAL://localhost:9293
listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
log.dirs=/var/lib/kafka/data-3

# SSL configuration
ssl.keystore.location=/etc/kafka/secrets/kafka-broker-3.keystore.p12
ssl.keystore.password=${KAFKA_SSL_PASSWORD}
ssl.keystore.type=PKCS12
ssl.key.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-3.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=

# Controller SSL config (no client auth)
listener.name.controller.ssl.client.auth=none
EOF

echo "============================================================"
echo "Formatting storage for Broker 3 with SCRAM credentials"
echo "============================================================"

kafka-storage format \
  --config /tmp/server.properties \
  --cluster-id $CLUSTER_ID \
  --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
  --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
  --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
  --ignore-formatted

echo "✅ Broker 3 storage formatted with SCRAM credentials"
echo ""

echo "============================================================"
echo "✅ KRaft bootstrap complete!"
echo "============================================================"
echo ""
echo "SCRAM users created:"
echo "  - kafka (inter-broker communication)"
echo "  - admin (cluster administrator)"
echo "  - manager_keuangan (full access to keuangan* topics)"
echo "  - freshgraduate_keuangan (read-only access to keuangan* topics)"
echo "  - ceo (full access to all topics)"
echo "  - debezium (CDC producer)"
echo "  - connector (Kafka Connect consumer)"
echo ""
echo "Brokers can now start with KRaft mode and SASL authentication."
