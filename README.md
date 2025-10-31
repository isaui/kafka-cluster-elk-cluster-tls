# Kafka Secure Cluster with KRaft Mode + SASL Authentication

🚀 Apache Kafka cluster running in **KRaft mode** (ZooKeeper-free) with security: TLS encryption, SCRAM-SHA-256 authentication, and fine-grained ACL authorization.

## Architecture

```
┌────────────────────────────────────────────────────────────────────────┐
│                   Kafka KRaft Cluster (3 Combined Nodes)               │
│   ┌──────────────┐    ┌──────────────┐    ┌──────────────┐           │
│   │  Broker 1    │◄──▶│  Broker 2    │◄──▶│  Broker 3    │           │
│   │ Client: 9094 │    │ Client: 9194 │    │ Client: 9294 │           │
│   │ Controller: │    │ Controller: │    │ Controller: │           │
│   │   19093      │    │   19193      │    │   19293      │           │
│   │ (SASL_SSL)   │    │ (SASL_SSL)   │    │ (SASL_SSL)   │           │
│   └──────────────┘    └──────────────┘    └──────────────┘           │
│          ▲                    ▲                    ▲                   │
│          │    KRaft Quorum    │    (Raft Protocol) │                   │
│          └────────────────────┴────────────────────┘                   │
│                     No ZooKeeper Required! 🎉                          │
└────────────────────────────────────────────────────────────────────────┘
                               │
        ┌──────────────────────┼──────────────────────┐
        │                      │                      │
 ┌──────▼──────┐    ┌──────────▼────────┐   ┌────────▼────────┐
 │  Kafka UI   │    │ Kafka Connect ES  │   │  Debezium CDC   │
 │  :8080      │    │ :8084 (Sink)      │   │  :8083          │
 │  Monitoring │    │ ↓ Elasticsearch   │   │  ↑ PostgreSQL   │
 └─────────────┘    └───────────────────┘   └─────────────────┘
                             │                       │
                    ┌────────▼────────┐             │
                    │  Watchdog       │             │
                    │  Auto-restart   │             │
                    └─────────────────┘             │
                             │                       │
                    ┌────────▼────────┐    ┌────────▼────────┐
                    │ Elasticsearch   │    │ PostgreSQL DB   │
                    │ :9200 (API)     │    │ :5432           │
                    │ :5601 (Kibana)  │    │ audit tables    │
                    └─────────────────┘    └─────────────────┘
```

## Security Features

### 1. **KRaft Mode (ZooKeeper-Free)**
- ✅ Simplified architecture - no external coordination service
- ✅ Improved scalability and faster metadata operations
- ✅ Raft-based consensus for metadata management
- ✅ Combined broker+controller nodes (process.roles=broker,controller)

### 2. **Multi-Layer Listener Security**

**CONTROLLER Listener** (Internal - Port 19093)
- Protocol: SASL_SSL with PLAIN + mTLS
- Authentication: PLAIN (KRaft limitation - SCRAM not supported for controller)
- Encryption: TLS with mutual certificate verification
- Exposure: Not exposed to host - Docker network only

**BROKER Listener** (Inter-broker - Port 29092)
- Protocol: SASL_SSL with SCRAM + mTLS  
- Authentication: SCRAM-SHA-256 (strong hashed credentials)
- Encryption: TLS with mutual certificate verification
- Exposure: Not exposed to host - Docker network only

**CLIENT Listeners** (External - Ports 9094, 9194, 9294)
- Protocol: SASL_SSL (one-way TLS)
- Authentication: SCRAM-SHA-256
- Encryption: TLS (server-side certificates only)
- Exposure: Exposed to host machine for client access

### 3. **SCRAM-SHA-256 Authentication**
- Credentials stored securely in KRaft metadata
- Bootstrap during kafka-storage format phase
- No plaintext passwords in config files
- Dynamic password injection via environment variables

### 4. **Fine-Grained ACLs**
- Topic-level access control
- Role-based permissions (CEO, Manager, Junior)
- Consumer group restrictions
- Cluster operation controls
- StandardAuthorizer for KRaft mode

### 5. **Kafka UI Authentication**
- Login form authentication
- Protects web dashboard access
- Environment-based credentials

## Prerequisites

- Docker & Docker Compose
- 8GB RAM minimum
- Linux/macOS/Windows with WSL2

## Quick Start

### 1. Clone & Configure

```bash
# Clone repository
cd kafka

# Copy environment template
cp .env.example .env

# Edit passwords (IMPORTANT: Change default passwords!)
nano .env
```

### 2. Generate SSL Certificates

```bash
# Generate CA, broker, and client certificates
bash scripts/generate-ssl-certs.sh

# Certificates will be created in ./secrets/ directory
# Note: No ZooKeeper certificates needed in KRaft mode!
```

### 3. Start Kafka Cluster

```bash
# Start all services
docker-compose up -d

# Check logs
docker-compose logs -f

# Verify cluster health
docker-compose ps
```

### 4. Verify Setup

```bash
# Check KRaft cluster status
docker exec kafka-broker-1 kafka-metadata quorum --bootstrap-server kafka-broker-1:9093 \
  --command-config /tmp/admin.properties describe --status

# Check Kafka brokers
docker exec kafka-broker-1 kafka-broker-api-versions --bootstrap-server localhost:9094 \
  --command-config /tmp/admin.properties

# View ACLs
docker exec kafka-acl-setup kafka-acls --bootstrap-server kafka-broker-1:9093 \
  --command-config /tmp/admin.properties --list
```

### 5. Run Verification Tests (Recommended)

After cluster is running, verify security and functionality with these test scripts:

```bash
# Install Python dependencies
pip install -r requirements.txt

# Step 1: Verify SSL/TLS Encryption
# Tests that all Kafka brokers use TLS 1.3 encryption
python3 scripts/test-verify-encryption.py

# Step 2: Test SSL Producer/Consumer
# Verifies SASL+SSL authentication and basic produce/consume operations
python3 scripts/test-ssl-producer.py

# Step 3: Test ACL Permissions
# Validates role-based access control for all users (admin, ceo, manager, freshgraduate)
python3 scripts/test-acl-permissions.py
```

**Expected Results:**
- Encryption test: All 3 brokers accessible via TLS 1.3, non-TLS rejected
- SSL Producer test: Successfully authenticate and produce/consume messages
- ACL test: Each user has correct permissions according to their role

## User Roles & Permissions

### Admin (Super User)
- **Username:** `admin`
- **Password:** `KAFKA_ADMIN_PASS` (from .env)
- **Type:** Kafka Super User (bypasses ALL ACLs)
- **Permissions:**
  - Full cluster access without ACL checks
  - User management
  - ACL management
  - Cannot be restricted by ACLs

### CEO (God Mode via ACLs)
- **Username:** `ceo`
- **Password:** `CEO_PASSWORD` (from .env)
- **Type:** Regular user with ALL ACLs granted
- **Permissions:** 
  - ALL operations on ALL topics (via ACL grants)
  - ALL consumer groups (via ACL grants)
  - Cluster admin operations (via ACL grants)
- **Note:** Unlike admin, CEO permissions are ACL-based and can be revoked

### Manager Keuangan (Manager)
- **Username:** `manager_keuangan`
- **Password:** `MANAGER_KEUANGAN_PASSWORD` (from .env)
- **Permissions:**
  - Read/Write on `keuangan*` topics
  - Create new `keuangan*` topics
  - Access to all consumer groups

### Freshgraduate Keuangan (Junior)
- **Username:** `freshgraduate_keuangan`
- **Password:** `FRESHGRADUATE_KEUANGAN_PASSWORD` (from .env)
- **Permissions:**
  - Read-only on `keuangan*` topics
  - Cannot create or write to topics

## Environment Variables

Create `.env` file with the following variables:

```bash
# KRaft Cluster Configuration
CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk  # Generate with: docker run --rm confluentinc/cp-kafka:8.1.0 kafka-storage random-uuid

# Admin credentials
KAFKA_ADMIN_PASS=your-admin-password

# SSL/TLS credentials
KAFKA_SSL_PASSWORD=your-ssl-password

# Inter-broker SCRAM credentials
KAFKA_INTERNODE_PASSWORD=your-internode-password

# User passwords
MANAGER_KEUANGAN_PASSWORD=your-manager-password
FRESHGRADUATE_KEUANGAN_PASSWORD=your-junior-password
CEO_PASSWORD=your-ceo-password

# Kafka Connect user (consumer/producer for ES sink)
CONNECTOR_USER=connector
CONNECTOR_PASSWORD=connector-pass-123

# Debezium user (CDC producer)
DEBEZIUM_USER=debezium
DEBEZIUM_PASSWORD=debezium-pass-123

# Elasticsearch credentials
ELASTIC_PASSWORD=elastic-secret-pass
ELASTIC_CLUSTER_NAME=audit-logging-cluster

# Kafka UI web authentication
KAFKA_UI_USERNAME=admin
KAFKA_UI_PASSWORD=your-ui-password
```

**⚠️ SECURITY WARNING:** Never commit `.env` file to version control!

## Configuration Files

### Generated Dynamically (via sed):
- `/tmp/kafka_server_jaas.conf` - Kafka SASL config (brokers)
- `/tmp/zookeeper_jaas.conf` - ZooKeeper SASL config

### Static Templates:
- `config/kafka_server_jaas.conf` - Template with `__KAFKA_INTERNODE_PASSWORD__` placeholder
- `config/zookeeper_jaas.conf` - Template with `__KAFKA_INTERNODE_PASSWORD__` placeholder

### SSL Certificates:
```
secrets/
├── ca/
│   ├── ca-cert.pem          # Root CA certificate
│   └── ca-key.pem           # Root CA private key (KEEP SECRET!)
├── brokers/
│   ├── kafka-broker-1.keystore.p12
│   ├── kafka-broker-1.truststore.p12
│   ├── kafka-broker-2.keystore.p12
│   ├── kafka-broker-2.truststore.p12
│   ├── kafka-broker-3.keystore.p12
│   └── kafka-broker-3.truststore.p12
├── zookeeper/
│   ├── zookeeper.keystore.p12
│   └── zookeeper.truststore.p12
└── clients/
    ├── kafka-client.keystore.p12
    ├── kafka-client.truststore.p12
    ├── kafka-client-cert.pem
    └── kafka-client-key.pem
```

## Testing

### Automated Test Scripts

The cluster includes three automated test scripts to verify security and functionality:

#### 1. Encryption Verification

**Script:** `scripts/test-verify-encryption.py`

Tests SSL/TLS encryption on all Kafka brokers:
- Validates all 3 broker SSL ports (9093, 9193, 9293)
- Checks TLS 1.3 protocol and cipher suite
- Verifies brokers reject non-TLS connections

```bash
python3 scripts/test-verify-encryption.py
```

**Expected Output:**
```
TEST 1: Kafka Broker 1 SSL Port (9093)
[SUCCESS] Kafka Broker 1 SSL port (9093) accessible
   Protocol: TLSv1.3
   Cipher: ('TLS_AES_256_GCM_SHA384', 'TLSv1.3', 256)

TEST 2: Kafka Broker 2 SSL Port (9193)
[SUCCESS] Kafka Broker 2 SSL port (9193) accessible

TEST 3: Kafka Broker 3 SSL Port (9293)
[SUCCESS] Kafka Broker 3 SSL port (9293) accessible

TEST 4: Broker Rejects Non-TLS Connection
[SUCCESS] Server rejected non-TLS connection
```

#### 2. SSL Producer/Consumer Test

**Script:** `scripts/test-ssl-producer.py`

Tests SASL+SSL authentication and basic Kafka operations:
- Authenticates using SCRAM-SHA-256
- Produces test messages to topic
- Consumes messages back
- Verifies end-to-end encryption

```bash
python3 scripts/test-ssl-producer.py
```

**Expected Output:**
```
[SUCCESS] Producer authenticated successfully
[SUCCESS] Message produced to topic: test_topic
[SUCCESS] Consumer authenticated successfully
[SUCCESS] Message consumed: test message
```

#### 3. ACL Permission Test

**Script:** `scripts/test-acl-permissions.py`

Validates role-based access control for all users:
- **Admin**: Full access (superuser bypass)
- **CEO**: Full access via ACL grants (not superuser)
- **Manager**: Read/Write on keuangan* topics only
- **Freshgraduate**: Read-only on keuangan* topics

```bash
python3 scripts/test-acl-permissions.py
```

**Expected Output:**
```
TEST 1: ADMIN (Superuser)
  [SUCCESS] WRITE: SUCCESS
  [SUCCESS] READ: SUCCESS
  [EXPECTED] Access granted to non-keuangan topics

TEST 4: CEO (God Mode)
  [SUCCESS] WRITE: SUCCESS
  [SUCCESS] READ: SUCCESS
  [EXPECTED] Access granted to all topics via ACLs

TEST 2: MANAGER_KEUANGAN
  [SUCCESS] WRITE: SUCCESS (keuangan*)
  [SUCCESS] READ: SUCCESS (keuangan*)
  [EXPECTED] Access DENIED to non-keuangan topics

TEST 3: FRESHGRADUATE_KEUANGAN
  [DENIED] WRITE: DENIED (read-only)
  [SUCCESS] READ: SUCCESS (keuangan*)
```

### Manual Testing (Optional)

If you prefer manual testing with kafka-console tools:

#### Test Producer (as Manager)

```bash
# Create client config
cat > manager.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="manager_keuangan" password="your-manager-password";
ssl.truststore.location=./secrets/brokers/kafka-broker-1.truststore.p12
ssl.truststore.password=your-ssl-password
EOF

# Produce messages
docker exec -it kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic keuangan-test \
  --producer.config /tmp/manager.properties
```

#### Test Consumer (as Freshgraduate)

```bash
# Create client config
cat > freshgrad.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="freshgraduate_keuangan" password="your-junior-password";
ssl.truststore.location=./secrets/brokers/kafka-broker-1.truststore.p12
ssl.truststore.password=your-ssl-password
EOF

# Consume messages
docker exec -it kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic keuangan-test \
  --from-beginning \
  --consumer.config /tmp/freshgrad.properties
```

## Kafka UI

Access web interface at: **http://localhost:8080**

### Authentication

Kafka UI is protected with login form authentication.

**Login Credentials:**
- Username: Value from `KAFKA_UI_USERNAME` in .env (default: `admin`)
- Password: Value from `KAFKA_UI_PASSWORD` in .env

**Note:** 
- Web login credentials are separate from Kafka user credentials
- The dashboard connects to Kafka using the `admin` Kafka user (configured in docker-compose.yml)
- Basic authentication does not support RBAC (all logged-in users have full access)

### Features
- Topic management
- Consumer group monitoring
- Message browser
- Broker metrics
- ACL viewer
- Schema registry (if configured)

## Kafka Connect Elasticsearch Sink

This setup includes a production-ready **Kafka Connect Elasticsearch Sink** connector for streaming data from Kafka topics to Elasticsearch with guaranteed delivery semantics.

### Architecture

```
┌──────────────┐        ┌─────────────────────┐        ┌──────────────────┐
│ Kafka Topics │───────▶│ Kafka Connect ES    │───────▶│ Elasticsearch    │
│ - db-audit*  │        │ (Sink Connector)    │        │ :9200            │
│ - app-logs   │        │ :8084               │        │                  │
└──────────────┘        └─────────────────────┘        └──────────────────┘
                                  │
                                  │ monitors & restarts
                                  ▼
                        ┌─────────────────────┐
                        │ Watchdog Service    │
                        │ (Auto-recovery)     │
                        └─────────────────────┘
```

### Key Features

#### 1. **Guaranteed Delivery (Zero Data Loss)**

**Configuration:**
```json
{
  "errors.tolerance": "none",
  "consumer.override.enable.auto.commit": "false",
  "consumer.override.isolation.level": "read_committed"
}
```

**Behavior:**
- ✅ **Task fails immediately** on any error (bad records, ES downtime)
- ✅ **Framework-controlled commit** (no auto-commit)
- ✅ **Manual restart required** → forces investigation
- ✅ **Zero data loss** during failures

**Why NOT auto.commit:true?**

❌ **Problem with auto-commit:**
```
t=0s:   Poll 100 records (offset 0-99)
t=2s:   Process record 50 → ERROR → Task FAIL
t=5s:   Auto-commit offset 100 (background thread keeps running)
t=10m:  Manual restart → Resume from offset 100
→ Records 50-99 LOST permanently!
```

✅ **With auto.commit:false:**
```
t=0s:   Poll 100 records (offset 0-99)
t=2s:   Process record 50 → ERROR → Task FAIL
        No auto-commit (framework waits for explicit commit)
t=10m:  Manual restart → Resume from offset 50
→ Zero data loss, reprocess from failure point
```

#### 2. **Automatic Task Recovery (Watchdog Service)**

**Problem:** Kafka Connect does NOT auto-restart failed tasks when `errors.tolerance: none`

**Solution:** Custom watchdog service monitors connector health and auto-restarts tasks when Elasticsearch recovers.

**Features:**
- **Polls connector status** every 120 seconds
- **ES health check** before restart (green/yellow status)
- **Auto-restart failed tasks** when ES is healthy
- **Backoff protection** (max 3 restarts per 5 minutes)
- **Detailed logging** for monitoring

**Example logs:**
```
[2025-10-17 11:11:45] Kafka Connect Watchdog Started
[2025-10-17 11:11:45] Check Interval: 120s
[2025-10-17 11:11:45] Max Restarts: 3 per 300s

# Normal operation
[2025-10-17 11:13:45] All 1 task(s) healthy

# ES downtime detected
[2025-10-17 11:15:45] Detected 1 failed task(s) with ID(s): [0]
[2025-10-17 11:15:45] Elasticsearch is unhealthy - waiting for recovery...

# ES recovery - auto restart
[2025-10-17 11:17:45] Detected 1 failed task(s) with ID(s): [0]
[2025-10-17 11:17:45] Elasticsearch is healthy - proceeding with task restart...
[2025-10-17 11:17:46] Task 0: Restart successful
[2025-10-17 11:17:46] All task restart operations completed.

# Back to normal
[2025-10-17 11:19:45] All 1 task(s) healthy
```

**Monitor watchdog:**
```bash
# View real-time logs
docker logs -f kafka-connect-watchdog

# Check watchdog status
docker ps | grep watchdog
```

#### 3. **Security & Authentication**

**Kafka (SASL_SSL):**
- SCRAM-SHA-256 authentication
- TLS encryption
- ACL-based authorization
- User: `connector` (from `.env`)

**Elasticsearch:**
- HTTP Basic authentication
- X-Pack security enabled
- User: `elastic` (superuser)

#### 4. **Performance Tuning**

**Current settings (optimized for low latency):**
```json
{
  "max.buffered.records": "500",    // Buffer up to 500 records
  "batch.size": "5",                // Send in small batches
  "linger.ms": "500",               // Wait 500ms before send
  "flush.timeout.ms": "60000"       // 60s flush timeout
}
```

**For high throughput (adjust as needed):**
```json
{
  "batch.size": "1000",
  "linger.ms": "5000",
  "max.buffered.records": "10000"
}
```

### Kafka Connect vs Logstash

| Feature | Kafka Connect | Logstash | Winner |
|---------|--------------|----------|--------|
| **Offset Management** | Framework-controlled (safe) | Auto-commit risk | ✅ Connect |
| **Data Loss Prevention** | Zero loss with `auto.commit:false` | Risk with `auto_commit:true` | ✅ Connect |
| **Scalability** | Native distributed mode | External coordination needed | ✅ Connect |
| **Failure Handling** | Task-level isolation | Pipeline-level failure | ✅ Connect |
| **Schema Evolution** | Built-in schema registry support | Manual handling | ✅ Connect |
| **Operational Overhead** | Lower (Kafka ecosystem) | Higher (separate stack) | ✅ Connect |
| **Monitoring** | REST API + metrics | Complex (X-Pack or external) | ✅ Connect |
| **Transformations** | SMT (limited) | Rich filters (Grok, Ruby, etc.) | ✅ Logstash |
| **Learning Curve** | Steeper (Kafka concepts) | Easier (declarative config) | ✅ Logstash |

**Decision:** Use **Kafka Connect** for guaranteed delivery and operational simplicity in Kafka-centric architectures.

### Deployment

**1. Ensure environment variables set:**
```bash
# In .env file
CONNECTOR_USER=connector
CONNECTOR_PASSWORD=connector-pass-123
ELASTIC_PASSWORD=elastic-secret-pass
```

**2. Start services:**
```bash
# Start Kafka Connect ES + Watchdog
docker compose up -d kafka-connect-es kafka-connect-watchdog

# Monitor connector setup
docker logs -f kafka-connect-es-setup
```

**3. Verify connector:**
```bash
# Check connector status
curl -s http://localhost:8084/connectors/elasticsearch-sink-connector/status | jq

# Expected output:
{
  "name": "elasticsearch-sink-connector",
  "connector": {"state": "RUNNING"},
  "tasks": [{"id": 0, "state": "RUNNING"}]
}
```

**4. Test data flow:**
```bash
# Produce test message to Kafka
docker exec -it kafka-broker-1 kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic app-logs \
  --producer.config /tmp/connector.properties

# Check Elasticsearch
curl -u elastic:${ELASTIC_PASSWORD} \
  http://localhost:9200/app-logs/_search?pretty
```

### Configuration Files

**Connector config:** `config/kafka-connect/elasticsearch-sink.json`
```json
{
  "name": "elasticsearch-sink-connector",
  "config": {
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "topics": "app-logs,db-audit.audit.user_activities",
    "connection.url": "http://elasticsearch:9200",
    "errors.tolerance": "none",
    "consumer.override.enable.auto.commit": "false"
  }
}
```

**Watchdog script:** `scripts/connector-watchdog.sh`
- Monitors: `/connectors/{name}/status` endpoint
- Restarts: `POST /connectors/{name}/tasks/{id}/restart`
- Health check: `GET /_cluster/health` (ES)

### Troubleshooting Kafka Connect

**Task stuck in FAILED state:**
```bash
# Check task trace
curl -s http://localhost:8084/connectors/elasticsearch-sink-connector/status | jq '.tasks[0].trace'

# Manual restart
curl -X POST http://localhost:8084/connectors/elasticsearch-sink-connector/tasks/0/restart

# Check logs
docker logs kafka-connect-es
```

**Elasticsearch connection timeout:**
```bash
# Check ES health
curl -u elastic:${ELASTIC_PASSWORD} http://localhost:9200/_cluster/health

# Check network connectivity from Connect container
docker exec kafka-connect-es curl -I http://elasticsearch:9200

# Verify credentials
docker exec kafka-connect-es env | grep ELASTIC
```

**Watchdog not restarting tasks:**
```bash
# Check watchdog logs
docker logs -f kafka-connect-watchdog

# Verify watchdog can reach Connect API
docker exec kafka-connect-watchdog curl -s http://kafka-connect-es:8083/connectors

# Verify watchdog can reach ES
docker exec kafka-connect-watchdog curl -s http://elasticsearch:9200/_cluster/health
```

**Offset not committing:**
- Verify `consumer.override.enable.auto.commit: false` is set
- Check task is completing flush() successfully
- Monitor consumer lag in Kafka UI

## Troubleshooting

### Brokers won't start

```bash
# Check format-init logs (KRaft storage formatting)
docker-compose logs kafka-format-init

# Check broker logs
docker-compose logs kafka-broker-1

# Common issue: CLUSTER_ID not set in .env
grep CLUSTER_ID .env

# Common issue: Storage already formatted with different cluster ID
# Solution: Clean volumes and restart
docker-compose down -v
docker-compose up -d
```

### Authentication failures

```bash
# Verify SCRAM users in KRaft metadata
docker exec kafka-broker-1 kafka-configs \
  --bootstrap-server kafka-broker-1:9093 \
  --command-config /tmp/admin.properties \
  --describe \
  --entity-type users

# Check JAAS config
docker exec kafka-broker-1 cat /tmp/kafka_server_jaas.conf

# Verify SCRAM credentials were added during format
docker-compose logs kafka-format-init | grep "SCRAM"
```

### Certificate issues

```bash
# Regenerate certificates
rm -rf secrets/
bash scripts/generate-ssl-certs.sh

# Restart cluster
docker-compose down -v
docker-compose up -d
```

### ACL not working

```bash
# List all ACLs
docker exec kafka-acl-setup kafka-acls \
  --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/admin.properties \
  --list

# Re-run ACL setup
docker-compose restart kafka-acl-setup
docker-compose logs kafka-acl-setup
```

## Project Structure

```
kafka/
├── docker-compose.yml                    # Main orchestration file (KRaft mode)
├── .env                                  # Environment variables (git-ignored)
├── .env.example                         # Template for .env
├── README.md                            # This file
├── SECURITY_CONFIG.md                   # Security architecture documentation
├── TESTING_GUIDE.md                     # Testing and verification guide
├── config/
│   ├── kafka_server_jaas.conf          # Kafka JAAS template (broker/client)
│   └── kafka-connect/
│       └── elasticsearch-sink.json      # ES sink connector config
├── scripts/
│   ├── generate-ssl-certs.sh           # SSL certificate generator
│   ├── format-all-brokers.sh           # KRaft storage formatter with SCRAM
│   ├── setup-acls.sh                   # ACL configuration
│   ├── setup-elasticsearch-sink.sh     # ES connector deployment
│   ├── setup-elasticsearch-users.sh    # ES user setup
│   ├── connector-watchdog.sh           # Auto-restart watchdog service
│   ├── app-log-simulator.py            # Test data generator
│   └── db-data-generator.py            # Database CDC simulator
├── docker/
│   ├── kafka-connect/
│   │   └── Dockerfile                  # Kafka Connect with ES plugin
│   └── watchdog/
│       └── Dockerfile                  # Watchdog service image
├── docker-vol/                          # KRaft storage (bind-mounted)
│   ├── broker-1-data/
│   ├── broker-2-data/
│   └── broker-3-data/
└── secrets/                            # SSL certificates (auto-generated)
    ├── ca/                              # Certificate Authority
    ├── brokers/                         # Broker keystores & truststores
    └── clients/                         # Client certificates
```

## Startup Sequence

1. **kafka-format-init** formats KRaft storage with SCRAM credentials (admin, kafka, ceo, manager, freshgraduate, connector, debezium)
2. **Kafka Brokers (1, 2, 3)** start in KRaft mode with:
   - Combined broker+controller roles
   - SASL_SSL authentication (SCRAM for clients, PLAIN for controller)
   - mTLS for inter-broker and controller communication
3. **kafka-acl-setup** configures topic ACLs for all users
4. **Elasticsearch** starts with X-Pack security
5. **elasticsearch-init** creates connector user in ES
6. **Kafka Connect ES** starts with Confluent ES sink connector
7. **kafka-connect-es-setup** deploys elasticsearch-sink-connector
8. **kafka-connect-watchdog** monitors connector health and auto-restarts tasks
9. **Debezium Connect** starts for PostgreSQL CDC (optional)
10. **Kafka UI** connects for monitoring (KRaft mode - no ZooKeeper needed)

## Security Best Practices

### DO:
- Change all default passwords in `.env`
- Regenerate SSL certificates for production
- Use strong passwords (min 16 characters)
- Rotate credentials regularly
- Monitor failed authentication attempts
- Keep CA private key secure (`secrets/ca/ca-key.pem`)

### DON'T:
- Commit `.env` file to Git
- Expose broker ports to public internet
- Share CA private key
- Use default passwords in production
- Disable SSL/TLS encryption
- Grant unnecessary permissions

## Additional Resources

- [Apache Kafka Security](https://kafka.apache.org/documentation/#security)
- [Confluent Security Guide](https://docs.confluent.io/platform/current/security/index.html)
- [ZooKeeper Security](https://zookeeper.apache.org/doc/current/zookeeperProgrammers.html#sc_ZooKeeperAccessControl)
- [SCRAM Authentication](https://kafka.apache.org/documentation/#security_sasl_scram)

## License

This project is provided as-is for educational and production use.

## Contributing

Contributions welcome! Please ensure all security features remain intact.

---

Made for secure Kafka deployments.
