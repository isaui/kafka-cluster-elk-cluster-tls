#!/bin/sh

set -e

echo "======================================================"
echo "Elasticsearch User Setup"
echo "======================================================"

# Wait for Elasticsearch to be ready
echo "Waiting for Elasticsearch to be ready..."
for i in $(seq 1 30); do
    if curl -s -u "elastic:${ELASTIC_PASSWORD}" http://elasticsearch:9200/_cluster/health > /dev/null 2>&1; then
        echo "[SUCCESS] Elasticsearch is ready!"
        break
    fi
    echo "  Attempt $i/30 - Elasticsearch not ready yet, waiting 5s..."
    sleep 5
done

# Set password for kibana_system user (built-in)
echo ""
echo "Setting password for kibana_system user..."
response=$(curl -s -w "\n%{http_code}" -X POST "http://elasticsearch:9200/_security/user/kibana_system/_password" \
    -u "elastic:${ELASTIC_PASSWORD}" \
    -H "Content-Type: application/json" \
    -d "{\"password\":\"${ELASTIC_PASSWORD}\"}")

http_code=$(echo "$response" | tail -n 1)
if [ "$http_code" -eq 200 ]; then
    echo "[SUCCESS] kibana_system password configured!"
else
    echo "[WARNING] HTTP $http_code - kibana_system password may already be set"
fi

# Create connector_writer user with permissions to write to indexes
echo ""
echo "Creating connector_writer user..."
response=$(curl -s -w "\n%{http_code}" -X POST "http://elasticsearch:9200/_security/user/${CONNECTOR_USER}" \
    -u "elastic:${ELASTIC_PASSWORD}" \
    -H "Content-Type: application/json" \
    -d "{
      \"password\": \"${CONNECTOR_PASSWORD}\",
      \"roles\": [\"superuser\"]
    }"
)

http_code=$(echo "$response" | tail -n 1)
if [ "$http_code" -eq 200 ] || [ "$http_code" -eq 201 ]; then
    echo "[SUCCESS] ${CONNECTOR_USER} user created!"
else
    echo "[WARNING] HTTP $http_code - ${CONNECTOR_USER} user may already exist"
fi

echo ""
echo "=========================================="
echo "Elasticsearch Users Setup Complete!"
echo "=========================================="
echo ""
echo "Users configured:"
echo "  - kibana_system (for Kibana)"
echo "  - ${CONNECTOR_USER} (for Kafka Connect)"
echo ""
