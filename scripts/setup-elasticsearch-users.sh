#!/bin/sh

set -e

echo "======================================================"
echo "Elasticsearch User Setup"
echo "======================================================"

# Wait for Elasticsearch to be ready
echo ""
echo "Waiting for Elasticsearch availability..."
until curl -s http://elasticsearch-1:9200 | grep -q "missing authentication credentials"; do
    echo "  Elasticsearch not ready yet, waiting 10s..."
    sleep 10
done
echo "[SUCCESS] Elasticsearch is ready!"

# Wait for all 3 nodes to join the cluster
echo ""
echo "Waiting for all 3 nodes to join cluster..."
until [ $(curl -s -u "elastic:${ELASTIC_PASSWORD}" http://elasticsearch-1:9200/_cat/nodes 2>/dev/null | wc -l) -eq 3 ]; do
    node_count=$(curl -s -u "elastic:${ELASTIC_PASSWORD}" http://elasticsearch-1:9200/_cat/nodes 2>/dev/null | wc -l)
    echo "  Current nodes: ${node_count}/3, waiting 10s..."
    sleep 10
done
echo "[SUCCESS] All 3 nodes have joined the cluster!"

# Set password for kibana_system user (built-in)
echo ""
echo "Setting password for kibana_system user..."
until curl -s -X POST "http://elasticsearch-1:9200/_security/user/kibana_system/_password" \
    -u "elastic:${ELASTIC_PASSWORD}" \
    -H "Content-Type: application/json" \
    -d "{\"password\":\"${KIBANA_PASSWORD}\"}" | grep -q "^{}"; do
    echo "  Retrying password set, waiting 10s..."
    sleep 10
done
echo "[SUCCESS] kibana_system password configured!"

# Create connector_writer user with permissions to write to indexes
echo ""
echo "Creating ${CONNECTOR_USER} user..."
until curl -s -X POST "http://elasticsearch-1:9200/_security/user/${CONNECTOR_USER}" \
    -u "elastic:${ELASTIC_PASSWORD}" \
    -H "Content-Type: application/json" \
    -d "{\"password\":\"${CONNECTOR_PASSWORD}\",\"roles\":[\"superuser\"]}" | grep -q "created"; do
    echo "  Retrying user creation, waiting 10s..."
    sleep 10
done
echo "[SUCCESS] ${CONNECTOR_USER} user created!"

echo ""
echo "=========================================="
echo "Elasticsearch Users Setup Complete!"
echo "=========================================="
echo ""
echo "Users configured:"
echo "  - kibana_system (for Kibana)"
echo "  - ${CONNECTOR_USER} (for Kafka Connect)"
echo ""
