#!/bin/bash
set -e

echo "============================================================"
echo "Kafka Broker Storage Formatter"
echo "Node ID: ${KAFKA_NODE_ID}"
echo "============================================================"

# Use CLUSTER_ID from environment variable (set in docker-compose.yml)
# Default value if not set
CLUSTER_ID="${CLUSTER_ID:-MkU3OEVBNTcwNTJENDM2Qk}"

echo "Using Cluster ID: $CLUSTER_ID"

# Check if storage is already formatted
if [ ! -f "/var/lib/kafka/data/meta.properties" ]; then
  echo ""
  echo "============================================================"
  echo "Formatting storage for Node ${KAFKA_NODE_ID}"
  echo "============================================================"
  
  # Create temporary server.properties for format command
  # Note: This must match the runtime configuration from environment variables
  cat > /tmp/format_server.properties <<EOF
process.roles=${KAFKA_PROCESS_ROLES}
node.id=${KAFKA_NODE_ID}
controller.quorum.voters=${KAFKA_CONTROLLER_QUORUM_VOTERS}
listeners=${KAFKA_LISTENERS}
advertised.listeners=${KAFKA_ADVERTISED_LISTENERS}
listener.security.protocol.map=${KAFKA_LISTENER_SECURITY_PROTOCOL_MAP}
inter.broker.listener.name=${KAFKA_INTER_BROKER_LISTENER_NAME}
controller.listener.names=${KAFKA_CONTROLLER_LISTENER_NAMES}
log.dirs=${KAFKA_LOG_DIRS}

# SSL configuration
ssl.keystore.location=${KAFKA_SSL_KEYSTORE_LOCATION}
ssl.keystore.password=${KAFKA_SSL_KEYSTORE_PASSWORD}
ssl.keystore.type=${KAFKA_SSL_KEYSTORE_TYPE}
ssl.key.password=${KAFKA_SSL_KEY_PASSWORD}
ssl.truststore.location=${KAFKA_SSL_TRUSTSTORE_LOCATION}
ssl.truststore.password=${KAFKA_SSL_TRUSTSTORE_PASSWORD}
ssl.truststore.type=${KAFKA_SSL_TRUSTSTORE_TYPE}
ssl.endpoint.identification.algorithm=${KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM}

# Controller SSL config (no client auth)
listener.name.controller.ssl.client.auth=${KAFKA_LISTENER_NAME_CONTROLLER_SSL_CLIENT_AUTH}
EOF
  
  echo "✅ Temporary server.properties created"
  
  # Run kafka-storage format with SCRAM users
  kafka-storage format \
    --cluster-id="$CLUSTER_ID" \
    --config=/tmp/format_server.properties \
    --add-scram "SCRAM-SHA-256=[name=kafka,password=${KAFKA_INTERNODE_PASSWORD}]" \
    --add-scram "SCRAM-SHA-256=[name=admin,password=${KAFKA_ADMIN_PASS}]" \
    --add-scram "SCRAM-SHA-256=[name=manager_keuangan,password=${MANAGER_KEUANGAN_PASSWORD}]" \
    --add-scram "SCRAM-SHA-256=[name=freshgraduate_keuangan,password=${FRESHGRADUATE_KEUANGAN_PASSWORD}]" \
    --add-scram "SCRAM-SHA-256=[name=ceo,password=${CEO_PASSWORD}]" \
    --add-scram "SCRAM-SHA-256=[name=debezium,password=${DEBEZIUM_PASSWORD}]" \
    --add-scram "SCRAM-SHA-256=[name=connector,password=${CONNECTOR_PASSWORD}]" \
    --ignore-formatted
  
  echo "✅ Storage formatted successfully for Node ${KAFKA_NODE_ID}"
else
  echo "✅ Storage already formatted. Skipping format step."
fi

echo ""
echo "============================================================"
echo "Starting Kafka Broker ${KAFKA_NODE_ID}..."
echo "============================================================"
