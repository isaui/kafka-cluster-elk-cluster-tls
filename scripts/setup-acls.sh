#!/bin/bash
set -e

echo "Waiting for Kafka brokers to be ready..."
sleep 15

echo "============================================================"
echo "Setting up ACLs for Finance Team (KRaft Mode)"
echo "============================================================"
echo "Note: ACL commands work the same in KRaft mode"
echo "      Metadata is now stored in Kafka itself, not ZooKeeper"
echo "============================================================"

BOOTSTRAP_SERVER="kafka-broker-1:9093"

# Create temporary config file with SASL + SSL credentials
# Port 9093 (CLIENT listener) uses SASL_SSL WITHOUT mTLS - simpler for admin clients!
# Port 29092 (BROKER listener) uses SASL_SSL WITH mTLS - for inter-broker only
cat > /tmp/admin.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${KAFKA_ADMIN_PASS}";

# Server verification (truststore)
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}

# Note: No keystore needed - CLIENT listener doesn't require client certificates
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

# Allow ALL operations on ALL topics (wildcard *)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --topic '*'

# Allow ALL operations on ALL consumer groups (wildcard *)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --group '*'

# Allow ALL cluster operations
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --cluster

# Allow ALL transactional IDs (for EOS producers)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --transactional-id '*'

echo "✅ ACLs for ceo configured (God Mode - ALL resources)"

# ============================================================
# ACLs for Debezium (Producer to db-audit* topics)
# ============================================================
echo ""
echo "Setting up ACLs for: debezium"
echo "Permissions: Write to db-audit* topics (CDC from PostgreSQL)"

# Allow WRITE on literal 'db-audit' topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Write \
  --topic 'db-audit'

# Allow WRITE on db-audit* prefixed topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Write \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow DESCRIBE on literal 'db-audit' topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Describe \
  --topic 'db-audit'

# Allow DESCRIBE on db-audit* prefixed topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Describe \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow CREATE on literal 'db-audit' topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:debezium" \
  --operation Create \
  --topic 'db-audit'

# Allow CREATE on db-audit* prefixed topics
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
# ACLs for Connector User (Kafka Connect - Consumer from Kafka, Producer to Elasticsearch)
# ============================================================
echo ""
echo "Setting up ACLs for: connector"
echo "Permissions: Read from db-audit* and app-logs topics"

# Allow READ on literal 'db-audit' topic (exact match)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Read \
  --topic 'db-audit'

# Allow READ on db-audit* prefixed topics (e.g., db-audit.users, db-audit.orders)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Read \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow READ on app-logs topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Read \
  --topic 'app-logs'

# Allow DESCRIBE on literal 'db-audit' topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Describe \
  --topic 'db-audit'

# Allow DESCRIBE on db-audit* prefixed topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Describe \
  --topic 'db-audit' \
  --resource-pattern-type prefixed

# Allow DESCRIBE on app-logs topic
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Describe \
  --topic 'app-logs'

# Allow consumer group operations (READ + DESCRIBE)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Read \
  --group 'connector-consumer-group'

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation Describe \
  --group 'connector-consumer-group'

echo "✅ ACLs for connector configured (literal + prefixed patterns)"

# ============================================================
# ACLs for Kafka Connect ES (Internal Topics)
# ============================================================
echo ""
echo "Setting up ACLs for: connector (Kafka Connect ES internal topics)"
echo "Permissions: Full access to _kafka-connect-es-* topics and consumer group"

# Allow ALL operations on Kafka Connect internal topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation All \
  --topic '_kafka-connect-es-configs'

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation All \
  --topic '_kafka-connect-es-offsets'

kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation All \
  --topic '_kafka-connect-es-status'

# Allow consumer group operations for Kafka Connect
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation All \
  --group 'kafka-connect-es-group'

# Allow ALL consumer groups starting with 'connect-' (for connector consumer groups)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:connector" \
  --operation All \
  --group 'connect-' \
  --resource-pattern-type prefixed

echo "✅ ACLs for Kafka Connect ES internal topics and consumer groups configured"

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
