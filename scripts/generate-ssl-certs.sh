#!/bin/bash

# SSL Certificate Generation Script for Kafka Cluster and Elasticsearch (PKCS12 Format)
# Generates self-signed CA and PKCS12 keystores for:
# - 3 Kafka brokers
# - ZooKeeper
# - Kafka clients
# - 3 Elasticsearch nodes

set -e

# Load environment variables from .env file
if [ -f ".env" ]; then
    echo "Loading SSL password from .env file..."
    export $(grep -v '^#' .env | grep KAFKA_SSL_PASSWORD | xargs)
else
    echo "WARNING: .env file not found! Using default password."
fi

# Configuration
SECRETS_DIR="./secrets"
CA_DIR="$SECRETS_DIR/ca"
BROKER_DIR="$SECRETS_DIR/brokers"
ZOOKEEPER_DIR="$SECRETS_DIR/zookeeper"
CLIENT_DIR="$SECRETS_DIR/clients"
ELASTICSEARCH_DIR="$SECRETS_DIR/elasticsearch"

# Certificate settings
VALIDITY_DAYS=3650
KEYSTORE_PASSWORD="${KAFKA_SSL_PASSWORD:-kafka-secret}"
TRUSTSTORE_PASSWORD="${KAFKA_SSL_PASSWORD:-kafka-secret}"
COUNTRY="US"
STATE="California"
CITY="SanFrancisco"  # No spaces to avoid ACL parsing issues
ORG="MyOrganization"
OU="Engineering"

echo "Using SSL password from environment: ${KEYSTORE_PASSWORD:0:5}*** (masked)"

echo "Generating SSL certificates for Kafka cluster and Elasticsearch with PKCS12 keystores..."

# Cleanup old certificates if exists
if [ -d "$SECRETS_DIR" ]; then
    echo "Cleaning up old certificates..."
    rm -rf "$SECRETS_DIR"
fi

# Create directories
mkdir -p "$CA_DIR" "$BROKER_DIR" "$ZOOKEEPER_DIR" "$CLIENT_DIR" "$ELASTICSEARCH_DIR"
echo "Directories created successfully"
echo ""

# Step 1: Generate CA (Certificate Authority)
echo "Step 1: Generating Certificate Authority (CA)..."
openssl genpkey -algorithm RSA -out "$CA_DIR/ca-key.pem"

openssl req -x509 -new \
    -key "$CA_DIR/ca-key.pem" \
    -out "$CA_DIR/ca-cert.pem" \
    -days $VALIDITY_DAYS \
    -subj "/C=$COUNTRY/ST=$STATE/L=$CITY/O=$ORG/OU=$OU/CN=kafka-ca"

echo "CA certificate generated"
echo ""

# Step 2: Generate broker certificates and PKCS12 keystores
for i in 1 2 3; do
    BROKER_NAME="kafka-broker-$i"
    echo "Step 2.$i: Generating PKCS12 keystore for $BROKER_NAME..."
    
    # Generate private key
    openssl req -new -newkey rsa:4096 -nodes \
        -keyout "$BROKER_DIR/$BROKER_NAME-key.pem" \
        -out "$BROKER_DIR/$BROKER_NAME.csr" \
        -subj "/C=$COUNTRY/ST=$STATE/L=$CITY/O=$ORG/OU=$OU/CN=$BROKER_NAME"
    
    # Sign certificate with CA
    openssl x509 -req \
        -in "$BROKER_DIR/$BROKER_NAME.csr" \
        -CA "$CA_DIR/ca-cert.pem" \
        -CAkey "$CA_DIR/ca-key.pem" \
        -CAcreateserial \
        -out "$BROKER_DIR/$BROKER_NAME-cert.pem" \
        -days $VALIDITY_DAYS
    
    # Create PKCS12 keystore (industry standard)
    openssl pkcs12 -export \
        -in "$BROKER_DIR/$BROKER_NAME-cert.pem" \
        -inkey "$BROKER_DIR/$BROKER_NAME-key.pem" \
        -name kafka-broker \
        -out "$BROKER_DIR/$BROKER_NAME.keystore.p12" \
        -passout pass:$KEYSTORE_PASSWORD
    
    # Create PKCS12 truststore with CA certificate
    keytool -keystore "$BROKER_DIR/$BROKER_NAME.truststore.p12" \
        -alias CARoot \
        -import \
        -file "$CA_DIR/ca-cert.pem" \
        -storetype PKCS12 \
        -storepass $TRUSTSTORE_PASSWORD \
        -noprompt
    
    # Create credential files for Confluent Docker
    echo "$KEYSTORE_PASSWORD" > "$BROKER_DIR/${BROKER_NAME}_keystore_creds"
    echo "$KEYSTORE_PASSWORD" > "$BROKER_DIR/${BROKER_NAME}_key_creds"
    echo "$TRUSTSTORE_PASSWORD" > "$BROKER_DIR/${BROKER_NAME}_truststore_creds"
    
    # Cleanup intermediate files
    rm "$BROKER_DIR/$BROKER_NAME.csr" "$BROKER_DIR/$BROKER_NAME-key.pem" "$BROKER_DIR/$BROKER_NAME-cert.pem"
    
    echo "PKCS12 keystore and truststore for $BROKER_NAME generated"
done
echo ""

# Step 3: Generate ZooKeeper PKCS12 keystore
echo "Step 3: Generating PKCS12 keystore for ZooKeeper..."

# Generate private key and CSR
openssl req -new -newkey rsa:4096 -nodes \
    -keyout "$ZOOKEEPER_DIR/zookeeper-key.pem" \
    -out "$ZOOKEEPER_DIR/zookeeper.csr" \
    -subj "/C=$COUNTRY/ST=$STATE/L=$CITY/O=$ORG/OU=$OU/CN=zookeeper"

# Sign certificate with CA (same CA as Kafka brokers)
openssl x509 -req \
    -in "$ZOOKEEPER_DIR/zookeeper.csr" \
    -CA "$CA_DIR/ca-cert.pem" \
    -CAkey "$CA_DIR/ca-key.pem" \
    -CAcreateserial \
    -out "$ZOOKEEPER_DIR/zookeeper-cert.pem" \
    -days $VALIDITY_DAYS

# Create PKCS12 keystore
openssl pkcs12 -export \
    -in "$ZOOKEEPER_DIR/zookeeper-cert.pem" \
    -inkey "$ZOOKEEPER_DIR/zookeeper-key.pem" \
    -name zookeeper \
    -out "$ZOOKEEPER_DIR/zookeeper.keystore.p12" \
    -passout pass:$KEYSTORE_PASSWORD

# Create PKCS12 truststore with CA certificate (same CA as brokers)
keytool -keystore "$ZOOKEEPER_DIR/zookeeper.truststore.p12" \
    -alias CARoot \
    -import \
    -file "$CA_DIR/ca-cert.pem" \
    -storetype PKCS12 \
    -storepass $TRUSTSTORE_PASSWORD \
    -noprompt

# Create credential files
echo "$KEYSTORE_PASSWORD" > "$ZOOKEEPER_DIR/zookeeper_keystore_creds"
echo "$KEYSTORE_PASSWORD" > "$ZOOKEEPER_DIR/zookeeper_key_creds"
echo "$TRUSTSTORE_PASSWORD" > "$ZOOKEEPER_DIR/zookeeper_truststore_creds"

# Cleanup intermediate files
rm "$ZOOKEEPER_DIR/zookeeper.csr" "$ZOOKEEPER_DIR/zookeeper-key.pem" "$ZOOKEEPER_DIR/zookeeper-cert.pem"

echo "PKCS12 keystore and truststore for ZooKeeper generated"
echo ""

# Step 4: Generate client PKCS12 keystore (for Kafka UI and clients)
echo "Step 4: Generating client PKCS12 keystore..."

# Generate private key and CSR
openssl req -new -newkey rsa:4096 -nodes \
    -keyout "$CLIENT_DIR/kafka-client-key.pem" \
    -out "$CLIENT_DIR/kafka-client.csr" \
    -subj "/C=$COUNTRY/ST=$STATE/L=$CITY/O=$ORG/OU=$OU/CN=kafka-client"

# Sign certificate with CA
openssl x509 -req \
    -in "$CLIENT_DIR/kafka-client.csr" \
    -CA "$CA_DIR/ca-cert.pem" \
    -CAkey "$CA_DIR/ca-key.pem" \
    -CAcreateserial \
    -out "$CLIENT_DIR/kafka-client-cert.pem" \
    -days $VALIDITY_DAYS

# Create PKCS12 keystore (industry standard)
openssl pkcs12 -export \
    -in "$CLIENT_DIR/kafka-client-cert.pem" \
    -inkey "$CLIENT_DIR/kafka-client-key.pem" \
    -name kafka-client \
    -out "$CLIENT_DIR/kafka-client.keystore.p12" \
    -passout pass:$KEYSTORE_PASSWORD

# Create PKCS12 truststore with CA certificate
keytool -keystore "$CLIENT_DIR/kafka-client.truststore.p12" \
    -alias CARoot \
    -import \
    -file "$CA_DIR/ca-cert.pem" \
    -storetype PKCS12 \
    -storepass $TRUSTSTORE_PASSWORD \
    -noprompt

# Cleanup intermediate files (keep PEM for Python client)
rm "$CLIENT_DIR/kafka-client.csr"

echo "Client PKCS12 keystore and truststore generated"
echo "Client PEM files kept for Python/other clients"
echo ""

# Step 5: Generate Elasticsearch node PKCS12 keystores (3 nodes)
echo "Step 5: Generating Elasticsearch node PKCS12 keystores..."

for i in 1 2 3; do
    NODE_NAME="elasticsearch-$i"
    echo "  - Generating certificate for $NODE_NAME..."
    
    # Generate private key and CSR
    openssl req -new -newkey rsa:4096 -nodes \
        -keyout "$ELASTICSEARCH_DIR/$NODE_NAME-key.pem" \
        -out "$ELASTICSEARCH_DIR/$NODE_NAME.csr" \
        -subj "/C=$COUNTRY/ST=$STATE/L=$CITY/O=$ORG/OU=$OU/CN=$NODE_NAME"
    
    # Create SAN config for this node
    cat > "$ELASTICSEARCH_DIR/$NODE_NAME-san.cnf" <<EOF
[req]
distinguished_name = req_distinguished_name
req_extensions = v3_req

[req_distinguished_name]

[v3_req]
subjectAltName = @alt_names

[alt_names]
DNS.1 = $NODE_NAME
DNS.2 = localhost
IP.1 = 127.0.0.1
EOF
    
    # Sign certificate with CA including SAN extension
    openssl x509 -req \
        -in "$ELASTICSEARCH_DIR/$NODE_NAME.csr" \
        -CA "$CA_DIR/ca-cert.pem" \
        -CAkey "$CA_DIR/ca-key.pem" \
        -CAcreateserial \
        -out "$ELASTICSEARCH_DIR/$NODE_NAME-cert.pem" \
        -days $VALIDITY_DAYS \
        -extensions v3_req \
        -extfile "$ELASTICSEARCH_DIR/$NODE_NAME-san.cnf"
    
    # Create PKCS12 keystore
    openssl pkcs12 -export \
        -in "$ELASTICSEARCH_DIR/$NODE_NAME-cert.pem" \
        -inkey "$ELASTICSEARCH_DIR/$NODE_NAME-key.pem" \
        -name $NODE_NAME \
        -out "$ELASTICSEARCH_DIR/$NODE_NAME.p12" \
        -passout pass:$KEYSTORE_PASSWORD
    
    # Create PKCS12 truststore with CA certificate
    keytool -keystore "$ELASTICSEARCH_DIR/$NODE_NAME-truststore.p12" \
        -alias CARoot \
        -import \
        -file "$CA_DIR/ca-cert.pem" \
        -storetype PKCS12 \
        -storepass $TRUSTSTORE_PASSWORD \
        -noprompt
    
    # Cleanup intermediate files
    rm "$ELASTICSEARCH_DIR/$NODE_NAME.csr" "$ELASTICSEARCH_DIR/$NODE_NAME-key.pem" "$ELASTICSEARCH_DIR/$NODE_NAME-cert.pem" "$ELASTICSEARCH_DIR/$NODE_NAME-san.cnf"
    
    echo "    ✓ $NODE_NAME keystore and truststore generated"
done

echo "All Elasticsearch node PKCS12 keystores generated"
echo ""

echo ""
echo "All SSL certificates and PKCS12 keystores generated successfully!"
echo ""
echo "Generated files in secrets/ directory:"
echo "  - secrets/ca/ca-cert.pem (CA certificate - SAME CA for all services)"
echo "  - secrets/ca/ca-key.pem (CA private key - KEEP SECRET!)"
echo "  - secrets/brokers/kafka-broker-1.keystore.p12"
echo "  - secrets/brokers/kafka-broker-1.truststore.p12"
echo "  - secrets/brokers/kafka-broker-2.keystore.p12"
echo "  - secrets/brokers/kafka-broker-2.truststore.p12"
echo "  - secrets/brokers/kafka-broker-3.keystore.p12"
echo "  - secrets/brokers/kafka-broker-3.truststore.p12"
echo "  - secrets/zookeeper/zookeeper.keystore.p12"
echo "  - secrets/zookeeper/zookeeper.truststore.p12"
echo "  - secrets/clients/kafka-client.keystore.p12"
echo "  - secrets/clients/kafka-client.truststore.p12"
echo "  - secrets/clients/kafka-client-cert.pem"
echo "  - secrets/clients/kafka-client-key.pem"
echo "  - secrets/elasticsearch/elasticsearch-1.p12"
echo "  - secrets/elasticsearch/elasticsearch-1-truststore.p12"
echo "  - secrets/elasticsearch/elasticsearch-2.p12"
echo "  - secrets/elasticsearch/elasticsearch-2-truststore.p12"
echo "  - secrets/elasticsearch/elasticsearch-3.p12"
echo "  - secrets/elasticsearch/elasticsearch-3-truststore.p12"
echo ""
echo "Keystore password: $KEYSTORE_PASSWORD"
echo "Truststore password: $TRUSTSTORE_PASSWORD"
echo ""
echo "NOTE: All services use the SAME CA certificate (single root of trust)"
echo ""
echo "Folder structure:"
tree "$SECRETS_DIR" 2>/dev/null || find "$SECRETS_DIR" -type f 2>/dev/null || echo "Use 'ls -R secrets/' to view structure"
echo ""
echo "Next step: Run 'docker-compose up -d' from parent directory to start Kafka and Elasticsearch with SSL enabled"
