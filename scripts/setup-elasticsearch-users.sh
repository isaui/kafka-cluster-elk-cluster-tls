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

# Create logstash_writer user with permissions to write to indexes
echo ""
echo "Creating logstash_writer user..."
response=$(curl -s -w "\n%{http_code}" -X POST "http://elasticsearch:9200/_security/user/${LOGSTASH_USER}" \
    -u "elastic:${ELASTIC_PASSWORD}" \
    -H "Content-Type: application/json" \
    -d "{
        \"password\": \"${LOGSTASH_PASSWORD}\",
        \"roles\": [\"logstash_writer\", \"logstash_system\"],
        \"full_name\": \"Logstash Writer\",
        \"email\": \"logstash@example.com\"
    }")

http_code=$(echo "$response" | tail -n 1)
if [ "$http_code" -eq 200 ] || [ "$http_code" -eq 201 ]; then
    echo "[SUCCESS] ${LOGSTASH_USER} user created!"
else
    echo "[WARNING] HTTP $http_code - ${LOGSTASH_USER} user may already exist"
fi

echo ""
echo "======================================================"
echo "Elasticsearch User Setup Complete!"
echo "======================================================"
echo ""
echo "Users configured:"
echo "  - kibana_system (for Kibana)"
echo "  - ${LOGSTASH_USER} (for Logstash)"
echo ""
