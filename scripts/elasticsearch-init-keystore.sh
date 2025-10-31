#!/bin/bash

set -e

echo "Initializing Elasticsearch keystore with SSL passwords..."

# Create keystore if not exists
if [ ! -f /usr/share/elasticsearch/config/elasticsearch.keystore ]; then
    echo "Creating new Elasticsearch keystore..."
    /usr/share/elasticsearch/bin/elasticsearch-keystore create
fi

# Add SSL keystore password
echo "Adding keystore password..."
echo "$ELASTIC_SSL_PASSWORD" | /usr/share/elasticsearch/bin/elasticsearch-keystore add -xf xpack.security.transport.ssl.keystore.secure_password

# Add SSL truststore password
echo "Adding truststore password..."
echo "$ELASTIC_SSL_PASSWORD" | /usr/share/elasticsearch/bin/elasticsearch-keystore add -xf xpack.security.transport.ssl.truststore.secure_password

echo "Elasticsearch keystore initialized successfully!"
echo ""
echo "Starting Elasticsearch..."
exec /usr/local/bin/docker-entrypoint.sh
