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

# Allow ALL operations on ALL topics
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --topic '*'

# Allow ALL operations on ALL consumer groups
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --group '*'

# Allow CLUSTER operations (for admin tasks)
kafka-acls --bootstrap-server $BOOTSTRAP_SERVER \
  $COMMAND_CONFIG \
  --add \
  --allow-principal "User:ceo" \
  --operation All \
  --cluster

echo "✅ ACLs for ceo configured"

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
