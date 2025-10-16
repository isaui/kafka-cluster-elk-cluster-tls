# Audit Trail Logging System - Kafka + ELK Stack

Sistem audit trail logging menggunakan Kafka sebagai message broker dan ELK Stack untuk analisis dan visualisasi.

## Arsitektur System

```
[PostgreSQL WAL] → [Debezium CDC] → [Kafka Topics] → [Logstash] → [Elasticsearch] → [Kibana]
[Application Logs] ---------------→ [Kafka Topics] ↗
```

### Data Flow

1. **Database Audit (PostgreSQL WAL)**
   - PostgreSQL write operations → WAL (Write-Ahead Log)
   - Debezium capture CDC events before commit
   - Debezium publish ke Kafka topic: `db-audit.*`

2. **Application Logs**
   - Application send logs directly ke Kafka
   - Topic: `app-logs`

3. **Kafka Cluster**
   - 3 brokers with replication factor 3
   - Min ISR: 2
   - SASL_SSL + ACL security

4. **Logstash Pipeline**
   - Consumer dari Kafka topics
   - Transform & filter data
   - Producer ke Elasticsearch

5. **ELK Stack**
   - Elasticsearch: Index & store data
   - Kibana: Visualization & dashboard

## Service Architecture

### New Services (8 containers)

1. **postgres** - PostgreSQL database with WAL enabled
2. **debezium-connect** - CDC connector for PostgreSQL
3. **debezium-setup** - Init container for connector registration
4. **elasticsearch** - Search & analytics engine
5. **logstash** - Data pipeline processor
6. **kibana** - Visualization dashboard
7. **app-log-simulator** - Mock application (testing only)

### Existing Services (kept)

- **zookeeper** - Kafka coordination
- **kafka-broker-1,2,3** - Message brokers
- **kafka-init** - SCRAM user bootstrap
- **kafka-acl-setup** - ACL configuration
- **kafka-ui** - Kafka monitoring

## Port Mapping

| Service | Port | Description |
|---------|------|-------------|
| PostgreSQL | 5432 | Database |
| Debezium Connect | 8083 | REST API |
| Kafka Broker 1 | 9093 | External SSL |
| Kafka Broker 2 | 9193 | External SSL |
| Kafka Broker 3 | 9293 | External SSL |
| Elasticsearch | 9200 | HTTP API |
| Elasticsearch | 9300 | Transport |
| Logstash | 9600 | Monitoring |
| Kibana | 5601 | Web UI |
| Kafka UI | 8080 | Web UI |

## Prerequisites

1. Docker & Docker Compose
2. Minimum 8GB RAM (recommended 16GB)
3. SSL certificates generated (run `scripts/generate-ssl-certs.sh`)
4. `.env` file configured (copy from `.env.example`)

## Quick Start

### 1. Setup Environment

```bash
# Copy environment template
cp .env.example .env

# Edit passwords (IMPORTANT!)
nano .env
```

### 2. Generate SSL Certificates

```bash
bash scripts/generate-ssl-certs.sh
```

### 3. Start Full Stack

```bash
# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f
```

### 4. Verify Services

```bash
# Check PostgreSQL
docker exec postgres psql -U audituser -d auditdb -c "\dt audit.*"

# Check Kafka topics
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties --list

# Check Debezium connector
curl -s http://localhost:8083/connectors | jq

# Check Elasticsearch
curl -u elastic:elastic-secret-pass http://localhost:9200/_cluster/health | jq

# Check Logstash pipeline
curl http://localhost:9600/_node/stats/pipelines | jq
```

## Data Sources

### 1. PostgreSQL Database (Debezium CDC)

Sample tables created automatically:
- `audit.user_activities` - User action logs
- `audit.transaction_logs` - Transaction records
- `audit.system_events` - System events

**Test CDC:**

```bash
# Insert data to PostgreSQL
docker exec -it postgres psql -U audituser -d auditdb <<EOF
INSERT INTO audit.user_activities (user_id, action, resource, ip_address) 
VALUES ('user999', 'LOGIN', '/api/auth', '192.168.1.200');
EOF

# Check Kafka topic (should see new message)
docker exec kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic db-audit.audit.user_activities \
  --from-beginning \
  --max-messages 1 \
  --command-config /tmp/admin.properties
```

### 2. Application Logs

Simulator runs automatically and sends logs every 3 seconds.

**Manual test:**

```python
# Install kafka-python
pip install kafka-python

# Run simulator
python scripts/app-log-simulator.py --interval 2 --count 10
```

## Monitoring

### Kafka UI
- **URL:** http://localhost:8080
- **Username:** admin
- **Password:** (from .env `KAFKA_UI_PASSWORD`)

### Kibana Dashboard
- **URL:** http://localhost:5601
- **Username:** elastic
- **Password:** (from .env `ELASTIC_PASSWORD`)

### Debezium Connect API

```bash
# List connectors
curl http://localhost:8083/connectors | jq

# Connector status
curl http://localhost:8083/connectors/postgres-audit-connector/status | jq

# Connector config
curl http://localhost:8083/connectors/postgres-audit-connector | jq
```

### Elasticsearch Indices

```bash
# List indices
curl -u elastic:elastic-secret-pass http://localhost:9200/_cat/indices?v

# Count documents in audit index
curl -u elastic:elastic-secret-pass http://localhost:9200/audit-*/_count | jq

# Search audit logs
curl -u elastic:elastic-secret-pass http://localhost:9200/audit-*/_search?size=5 | jq
```

## Testing Failure Scenarios

### Scenario 1: Application/Database Down

```bash
# Stop PostgreSQL
docker-compose stop postgres

# Kafka & ELK should continue running
# Data buffered in Kafka

# Start PostgreSQL
docker-compose start postgres

# Debezium auto-reconnect and resume from last offset
```

### Scenario 2: Kafka Stack Down

```bash
# Stop all Kafka brokers
docker-compose stop kafka-broker-1 kafka-broker-2 kafka-broker-3

# Debezium will fail to send data
# Application logs will fail to send
# Logstash cannot consume

# Start Kafka
docker-compose start kafka-broker-1 kafka-broker-2 kafka-broker-3

# All services should reconnect
# Data might be lost if no local buffer
```

### Scenario 3: ELK Stack Down (CRITICAL - System akan ngadat!)

```bash
# Stop Elasticsearch
docker-compose stop elasticsearch

# Wait 30 seconds, check Logstash logs
docker-compose logs logstash

# You will see:
# - Connection refused errors
# - Consumer lag increasing (check Kafka UI)
# - Logstash retrying indefinitely
# - Memory usage increasing

# Check consumer lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Start Elasticsearch
docker-compose start elasticsearch

# Wait for Elasticsearch healthy
docker-compose logs -f elasticsearch

# Logstash will auto-reconnect BUT:
# - Offset stuck at last successful commit
# - Need manual intervention if hung
```

**Expected Problems:**
1. ❌ Logstash akan **retry infinitely** tanpa timeout
2. ❌ Consumer offset **tidak commit** karena ES down
3. ❌ Memory Logstash **terus naik** karena buffer penuh
4. ❌ Consumer lag **meningkat drastis**
5. ❌ Data **tidak masuk ES** meski Kafka normal

## Configuration Details

### Logstash Pipeline (BASIC - No Resilience)

File: `config/logstash/pipeline/kafka-to-es.conf`

**Masalah di config ini:**
- ❌ `enable_auto_commit: true` - Offset commit meski ES gagal
- ❌ No timeout untuk Elasticsearch output
- ❌ No retry limit (infinite retry)
- ❌ No Dead Letter Queue (DLQ)
- ❌ No circuit breaker

### Debezium Connector

File: `config/debezium/postgres-connector.json`

**Config penting:**
- `snapshot.mode: initial` - Full snapshot on first run
- `errors.tolerance: none` - Stop on error
- No retry policy configured

## Troubleshooting

### Debezium Not Capturing Changes

```bash
# Check connector status
curl http://localhost:8083/connectors/postgres-audit-connector/status | jq

# Check PostgreSQL WAL level
docker exec postgres psql -U audituser -d auditdb -c "SHOW wal_level;"
# Should be: logical

# Restart connector
curl -X POST http://localhost:8083/connectors/postgres-audit-connector/restart
```

### Logstash Stuck/Hanging

```bash
# Check Logstash logs
docker-compose logs logstash | tail -100

# Check consumer lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Force restart Logstash
docker-compose restart logstash
```

### Elasticsearch Out of Memory

```bash
# Check ES health
curl -u elastic:elastic-secret-pass http://localhost:9200/_cluster/health | jq

# Check node stats
curl -u elastic:elastic-secret-pass http://localhost:9200/_nodes/stats | jq

# Increase memory (edit docker-compose.yml)
# Change: ES_JAVA_OPTS=-Xms512m -Xmx512m
# To:     ES_JAVA_OPTS=-Xms1g -Xmx1g
```

### No Data in Elasticsearch

```bash
# 1. Check Logstash pipeline status
curl http://localhost:9600/_node/stats/pipelines | jq

# 2. Check Logstash consuming from Kafka
docker-compose logs logstash | grep "Subscribed to topic"

# 3. Check Elasticsearch connectivity from Logstash
docker exec logstash curl -u elastic:elastic-secret-pass http://elasticsearch:9200

# 4. Manual test: Send data to Kafka
docker exec kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic app-logs \
  --producer.config /tmp/admin.properties
# Type: {"message": "test", "timestamp": "2024-10-16T10:00:00Z"}
```

## Users & Permissions

| User | Password ENV | ACL Permissions |
|------|--------------|-----------------|
| admin | KAFKA_ADMIN_PASS | Superuser (all) |
| ceo | CEO_PASSWORD | Full access (all topics) |
| debezium | DEBEZIUM_PASSWORD | Write to db-audit* topics |
| logstash | LOGSTASH_PASSWORD | Read from db-audit*, app-logs |
| manager_keuangan | MANAGER_KEUANGAN_PASSWORD | Read/Write keuangan* |
| freshgraduate_keuangan | FRESHGRADUATE_KEUANGAN_PASSWORD | Read keuangan* |

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: deletes all data!)
docker-compose down -v

# Remove images
docker-compose down --rmi all
```

## Next Steps (Improvement - JANGAN IMPLEMENT DULU!)

Ini daftar improvement yang **TIDAK diimplementasi** di config basic ini:

1. ⏱️ Add timeout ke Elasticsearch output
2. 🔄 Configure retry limit di Logstash
3. 📮 Enable Dead Letter Queue (DLQ)
4. 💾 Manual offset commit (`enable_auto_commit: false`)
5. 🔌 Add circuit breaker pattern
6. 📊 Better error handling & monitoring
7. 🎯 Kafka retention policy tuning
8. 🏗️ Elasticsearch cluster (3 nodes untuk HA)

**Tujuan:** Experience masalah real dulu sebelum fix!

## File Structure

```
kafka/
├── docker-compose.yml              # Service orchestration (UPDATED)
├── .env.example                    # Environment template (UPDATED)
├── config/
│   ├── postgres/
│   │   └── init.sql               # Database initialization (NEW)
│   ├── debezium/
│   │   └── postgres-connector.json # Debezium config (NEW)
│   ├── logstash/
│   │   ├── logstash.yml           # Logstash settings (NEW)
│   │   └── pipeline/
│   │       └── kafka-to-es.conf   # Pipeline config (NEW)
│   ├── kafka_server_jaas.conf
│   └── zookeeper_jaas.conf
├── scripts/
│   ├── bootstrap-scram-users.sh   # Create Kafka users (UPDATED)
│   ├── setup-acls.sh              # Configure ACLs (UPDATED)
│   ├── setup-debezium-connector.sh # Deploy connector (NEW)
│   └── app-log-simulator.py       # Mock application (NEW)
└── secrets/                        # SSL certificates
```

---

**Status:** Basic configuration - ready to experience problems! 🔥
