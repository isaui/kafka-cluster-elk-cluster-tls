#!/bin/bash
set -e

echo "============================================================"
echo "Kafka Connect - Elasticsearch Sink Connector Setup"
echo "============================================================"
echo ""

# Wait for Kafka Connect
echo "[1] Waiting for Kafka Connect to be ready..."
max_attempts=30
attempt=0

while [ $attempt -lt $max_attempts ]; do
  if curl -s -o /dev/null -w "%{http_code}" http://kafka-connect-es:8083/ | grep -q "200"; then
    echo "✅ Kafka Connect is ready!"
    break
  fi
  
  attempt=$((attempt + 1))
  echo "Waiting... ($attempt/$max_attempts)"
  sleep 10
done

if [ $attempt -eq $max_attempts ]; then
  echo "❌ Kafka Connect not ready after $max_attempts attempts"
  exit 1
fi

echo ""
echo "[2] Checking for existing connector..."
if curl -s http://kafka-connect-es:8083/connectors | grep -q "elasticsearch-sink-connector"; then
  echo "Found existing connector, deleting..."
  curl -X DELETE http://kafka-connect-es:8083/connectors/elasticsearch-sink-connector
  sleep 5
fi

echo ""
echo "[3] Deploying Elasticsearch Sink Connector..."

# Replace environment variables in config
cat /opt/config/elasticsearch-sink.json | \
  sed "s/__ELASTIC_PASSWORD__/$ELASTIC_PASSWORD/g" | \
  sed "s/__CONNECTOR_USER__/$CONNECTOR_USER/g" | \
  sed "s/__CONNECTOR_PASSWORD__/$CONNECTOR_PASSWORD/g" | \
  sed "s/__KAFKA_SSL_PASSWORD__/$KAFKA_SSL_PASSWORD/g" | \
  curl -X POST \
  -H "Content-Type: application/json" \
  --data @- \
  http://kafka-connect-es:8083/connectors

echo ""
echo ""
echo "[4] Checking connector status..."
sleep 5

curl -s http://kafka-connect-es:8083/connectors/elasticsearch-sink-connector/status

echo ""
echo "============================================================"
echo "Connector Deployment Complete!"
echo "============================================================"
echo ""
echo "Check status:"
echo "  curl http://localhost:8084/connectors/elasticsearch-sink-connector/status | jq"
echo ""
echo "View logs:"
echo "  docker compose logs -f kafka-connect-es"
echo ""
