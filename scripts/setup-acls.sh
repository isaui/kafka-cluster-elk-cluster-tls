#!/bin/bash
set -e

echo "Waiting for Kafka brokers to be ready..."
sleep 15

echo "============================================================"
echo "Setting up ACLs for Finance Team"
echo "============================================================"

BOOTSTRAP_SERVER="kafka-broker-1:29092"

# Create temporary config file with SASL + SSL credentials
# Port 29092 uses SASL_SSL protocol - requires authentication + encryption!
cat > /tmp/admin.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${KAFKA_ADMIN_PASS}";
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}
EOF

COMMAND_CONFIG="--command-config /tmp/admin.properties"

# ============================================================
# ACLs for manager_keuangan (Full Access to keuangan* topics)
# ============================================================
echo ""
echo "Setting up ACLs for: manager_keuangan"
echo "Permissions: Read, Write, Describe on keuangan* topics"

# Allow READ on keuangan* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:manager_keuangan" \
  --operation Read \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow WRITE on keuangan* topics  
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:manager_keuangan" \
  --operation Write \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow DESCRIBE on keuangan* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:manager_keuangan" \
  --operation Describe \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow CREATE on keuangan* topics (needed for auto-create)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:manager_keuangan" \
  --operation Create \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow READ on consumer groups (needed for consuming)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:manager_keuangan" \
  --operation Read \
  --group '*'

echo "✅ ACLs for manager_keuangan configured"

# ============================================================
# ACLs for freshgraduate_keuangan (Read-Only on keuangan* topics)
# ============================================================
echo ""
echo "Setting up ACLs for: freshgraduate_keuangan"
echo "Permissions: Read-only on keuangan* topics"

# Allow READ on keuangan* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:freshgraduate_keuangan" \
  --operation Read \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow DESCRIBE on keuangan* topics (needed to list topics)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:freshgraduate_keuangan" \
  --operation Describe \
  --topic 'keuangan' \
  --resource-pattern-type prefixed

# Allow READ on consumer groups (needed for consuming)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:freshgraduate_keuangan" \
  --operation Read \
  --group '*'

echo "✅ ACLs for freshgraduate_keuangan configured"

# ============================================================
# ACLs for CEO (God Mode - Full Access to Everything)
# ============================================================
echo ""
echo "Setting up ACLs for: ceo"
echo "Permissions: FULL ACCESS to ALL topics and operations"

# Allow ALL operations on ALL topics (empty prefix = match all)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --topic '' \
  --resource-pattern-type prefixed

# Also allow literal wildcard (in case topic named '*' exists)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --topic '*' \
  --resource-pattern-type literal

# Allow ALL operations on ALL consumer groups (empty prefix = match all)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --group '' \
  --resource-pattern-type prefixed

# Allow CLUSTER operations (for admin tasks)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --cluster

echo "✅ ACLs for ceo configured (God Mode - ALL topics/groups)"

# ============================================================
# ACLs for Debezium (Producer to db-audit* topics)
# ============================================================
echo ""
echo "Setting up ACLs for: debezium"
echo "Permissions: Write to db-audit* topics (CDC from PostgreSQL)"

# Allow WRITE on db-audit* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Write \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow DESCRIBE on db-audit* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Describe \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow CREATE on db-audit* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Create \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow WRITE on Debezium internal topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Write \
  --topic 'debezium' \
  --resource-pattern-type prefixed

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Create \
  --topic 'debezium' \
  --resource-pattern-type prefixed

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Describe \
  --topic 'debezium' \
  --resource-pattern-type prefixed

# Allow READ on Debezium internal topics (for Connect framework)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Read \
  --topic 'debezium' \
  --resource-pattern-type prefixed

# Allow READ/WRITE on Connect internal topics (configs, offsets, statuses)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation All \
  --topic 'debezium_connect_configs'

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation All \
  --topic 'debezium_connect_offsets'

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation All \
  --topic 'debezium_connect_statuses'

# Allow READ/WRITE on heartbeat topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation All \
  --topic '__debezium-heartbeat' \
  --resource-pattern-type prefixed

# Allow consumer group operations for Debezium Connect
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Read \
  --group 'debezium-cluster'

echo "✅ ACLs for debezium configured"

# ============================================================
# ACLs for Logstash (Consumer from Kafka, Producer to Elasticsearch)
# ============================================================
echo ""
echo "Setting up ACLs for: logstash"
echo "Permissions: Read from db-audit* and app-logs topics"

# Allow READ on db-audit* topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:logstash" \
  --operation Read \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow READ on app-logs topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:logstash" \
  --operation Read \
  --topic 'app-logs'

# Allow DESCRIBE on topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:logstash" \
  --operation Describe \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:logstash" \
  --operation Describe \
  --topic 'app-logs'

# Allow consumer group operations
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:logstash" \
  --operation Read \
  --group 'logstash-consumer-group'

echo "✅ ACLs for logstash configured"

# ============================================================
# List all ACLs
# ============================================================
echo ""
echo "============================================================"
echo "Current ACL Configuration:"
echo "============================================================"
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER $COMMAND_CONFIG --list

echo ""
echo "✅ ACL setup complete!"
