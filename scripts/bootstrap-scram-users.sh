#!/bin/bash
set -e

echo "Waiting for ZooKeeper to be ready..."
sleep 5

echo "Bootstrapping SCRAM credentials directly to ZooKeeper (via SSL with X.509 client cert)..."

# Debug: Check if certificates exist
echo "Checking certificates..."
ls -la /etc/kafka/secrets/kafka-broker-1.keystore.p12 || echo "ERROR: Broker keystore not found!"
ls -la /etc/zookeeper/secrets/zookeeper.truststore.p12 || echo "ERROR: ZK truststore not found!"

# Create ZooKeeper TLS config file for kafka-configs command
cat > /tmp/zk-tls.properties <<EOF
zookeeper.ssl.client.enable=true
zookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty
zookeeper.ssl.keystore.location=/etc/kafka/secrets/kafka-broker-1.keystore.p12
zookeeper.ssl.keystore.password=${KAFKA_SSL_PASSWORD}
zookeeper.ssl.keystore.type=PKCS12
zookeeper.ssl.truststore.location=/etc/zookeeper/secrets/zookeeper.truststore.p12
zookeeper.ssl.truststore.password=${KAFKA_SSL_PASSWORD}
zookeeper.ssl.truststore.type=PKCS12
zookeeper.ssl.hostnameVerification=false
EOF

echo "ZooKeeper TLS config file created: /tmp/zk-tls.properties"
cat /tmp/zk-tls.properties
echo ""

ZK_HOST="zookeeper:2281"
echo "Connecting to ZooKeeper at $ZK_HOST (SSL with X.509 cert auth)"
echo ""

# Add kafka user for inter-broker communication BEFORE brokers start
# This solves the chicken-egg problem - credentials in ZK before brokers need them
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${KAFKA_INTERNODE_PASSWORD}]" \
  --entity-type users \
  --entity-name kafka

echo "✅ Inter-broker user 'kafka' credentials added to ZooKeeper"

# Add admin user for client access
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=$KAFKA_ADMIN_PASS]" \
  --entity-type users \
  --entity-name "admin"

echo "✅ Admin user 'admin' credentials added to ZooKeeper"

echo "Creating SCRAM user: manager_keuangan"

# Add manager_keuangan user with full access to keuangan* topics
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${MANAGER_KEUANGAN_PASSWORD}]" \
  --entity-type users \
  --entity-name "manager_keuangan"

echo "✅ User 'manager_keuangan' credentials added to ZooKeeper"

echo "Creating SCRAM user: freshgraduate_keuangan"

# Add freshgraduate_keuangan user with read-only access to keuangan* topics
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
  --entity-type users \
  --entity-name "freshgraduate_keuangan"

echo "✅ User 'freshgraduate_keuangan' credentials added to ZooKeeper"

echo "Creating SCRAM user: ceo"

# Add CEO user with full access to everything
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${CEO_PASSWORD}]" \
  --entity-type users \
  --entity-name "ceo"

echo "✅ User 'ceo' credentials added to ZooKeeper"

echo "Creating SCRAM user: debezium"

# Add Debezium user for CDC (producer to db-audit topics)
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${DEBEZIUM_PASSWORD}]" \
  --entity-type users \
  --entity-name "debezium"

echo "✅ User 'debezium' credentials added to ZooKeeper"

echo "Creating SCRAM user: connector"

# Add Connector user for Kafka Connect (consuming from Kafka and sending to Elasticsearch)
kafka-configs --zookeeper $ZK_HOST \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --alter \
  --add-config "SCRAM-SHA-256=[password=${CONNECTOR_PASSWORD}]" \
  --entity-type users \
  --entity-name "connector"

echo "✅ User 'connector' credentials added to ZooKeeper"

echo "SCRAM bootstrap complete. Brokers can now start with SASL authentication."
