#!/bin/bash

# ============================================================
# Debezium Connector Setup Script
# ============================================================
# This script registers the PostgreSQL connector with Debezium Connect
# ============================================================

set -e

DEBEZIUM_HOST="${DEBEZIUM_HOST:-debezium-connect:8083}"
CONNECTOR_CONFIG="/config/postgres-connector.json"
MAX_RETRIES=30
RETRY_INTERVAL=5

echo "======================================================"
echo "Debezium PostgreSQL Connector Setup"
echo "======================================================"
echo ""

# Function to check if Debezium Connect is ready
check_debezium_ready() {
    local retries=0
    echo "Waiting for Debezium Connect to be ready..."
    
    while [ $retries -lt $MAX_RETRIES ]; do
        if curl -sf http://${DEBEZIUM_HOST}/ > /dev/null 2>&1; then
            echo "[SUCCESS] Debezium Connect is ready!"
            return 0
        fi
        
        retries=$((retries + 1))
        echo "  Attempt $retries/$MAX_RETRIES - Debezium not ready yet, waiting ${RETRY_INTERVAL}s..."
        sleep $RETRY_INTERVAL
    done
    
    echo "[ERROR] Debezium Connect did not become ready after $MAX_RETRIES attempts"
    return 1
}

# Function to check if connector already exists
connector_exists() {
    local connector_name="$1"
    curl -sf http://${DEBEZIUM_HOST}/connectors/${connector_name} > /dev/null 2>&1
    return $?
}

# Function to delete existing connector
delete_connector() {
    local connector_name="$1"
    echo "Deleting existing connector: ${connector_name}..."
    curl -X DELETE http://${DEBEZIUM_HOST}/connectors/${connector_name}
    sleep 2
}

# Function to create connector
create_connector() {
    local config_file="$1"
    echo "Creating connector from config: ${config_file}"
    
    # Read connector name from config (without jq)
    local connector_name=$(grep '"name"' ${config_file} | sed 's/.*"name": *"\([^"]*\)".*/\1/')
    
    # Substitute environment variables in connector config
    local connector_json=$(cat ${config_file} | \
        sed "s/audituser/${POSTGRES_USER}/g" | \
        sed "s/auditpass123/${POSTGRES_PASSWORD}/g" | \
        sed "s/auditdb/${POSTGRES_DB}/g")
    
    # Register connector
    response=$(curl -s -w "\n%{http_code}" -X POST \
        -H "Content-Type: application/json" \
        -d "${connector_json}" \
        http://${DEBEZIUM_HOST}/connectors)
    
    http_code=$(echo "$response" | tail -n 1)
    body=$(echo "$response" | sed '$d')
    
    if [ "$http_code" -eq 201 ] || [ "$http_code" -eq 200 ]; then
        echo "[SUCCESS] Connector '${connector_name}' created successfully!"
        echo "$body"
        return 0
    else
        echo "[ERROR] Failed to create connector. HTTP Status: ${http_code}"
        echo "$body"
        return 1
    fi
}

# Function to check connector status
check_connector_status() {
    local connector_name="$1"
    echo ""
    echo "Checking connector status..."
    
    status=$(curl -s http://${DEBEZIUM_HOST}/connectors/${connector_name}/status)
    
    echo "$status"
    
    # Extract state without jq
    connector_state=$(echo "$status" | grep -o '"state":"[^"]*"' | head -1 | sed 's/"state":"\([^"]*\)"/\1/')
    
    if [ "$connector_state" == "RUNNING" ]; then
        echo "[SUCCESS] Connector is RUNNING"
        return 0
    else
        echo "[WARNING] Connector state: ${connector_state}"
        return 1
    fi
}

# Main execution
main() {
    # Wait for Debezium to be ready
    if ! check_debezium_ready; then
        exit 1
    fi
    
    echo ""
    echo "======================================================"
    echo "Registering PostgreSQL Connector"
    echo "======================================================"
    
    # Read connector name from config (without jq)
    CONNECTOR_NAME=$(grep '"name"' ${CONNECTOR_CONFIG} | sed 's/.*"name": *"\([^"]*\)".*/\1/')
    
    # Check if connector already exists
    if connector_exists "$CONNECTOR_NAME"; then
        echo "[INFO] Connector '${CONNECTOR_NAME}' already exists"
        echo "[INFO] Deleting and recreating..."
        delete_connector "$CONNECTOR_NAME"
    fi
    
    # Create connector
    if create_connector "$CONNECTOR_CONFIG"; then
        sleep 3
        check_connector_status "$CONNECTOR_NAME"
        
        echo ""
        echo "======================================================"
        echo "Connector Setup Complete!"
        echo "======================================================"
        echo ""
        echo "Connector details:"
        echo "  Name: ${CONNECTOR_NAME}"
        echo "  Database: postgres:5432/auditdb"
        echo "  Topic prefix: db-audit"
        echo ""
        echo "Check connector status:"
        echo "  curl http://debezium-connect:8083/connectors/${CONNECTOR_NAME}/status"
        echo ""
        echo "List all connectors:"
        echo "  curl http://debezium-connect:8083/connectors"
        echo ""
    else
        echo "[ERROR] Failed to setup connector"
        exit 1
    fi
}

# Run main function
main
