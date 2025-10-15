# Kafka Secure Cluster with SSL/TLS + SASL Authentication

 Apache Kafka cluster with security: mTLS encryption, SCRAM-SHA-256 authentication, and fine-grained ACL authorization.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Kafka Cluster (3 Brokers)                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  Broker 1    │  │  Broker 2    │  │  Broker 3    │     │
│  │  :9093 (SSL) │  │  :9193 (SSL) │  │  :9293 (SSL) │     │
│  │  SASL_SSL    │  │  SASL_SSL    │  │  SASL_SSL    │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│         │                 │                 │               │
│         └─────────────────┴─────────────────┘               │
│                           │                                 │
│                    ┌──────▼──────┐                         │
│                    │  ZooKeeper  │                         │
│                    │  :2281 (SSL)│                         │
│                    │  mTLS + SASL│                         │
│                    └─────────────┘                         │
└─────────────────────────────────────────────────────────────┘
                           │
                    ┌──────▼──────┐
                    │  Kafka UI   │
                    │  :8080      │
                    └─────────────┘
```

## Security Features

### 1. **SSL/TLS Encryption**
- All traffic encrypted with TLS 1.3
- Mutual TLS (mTLS) authentication between brokers and ZooKeeper
- X.509 certificates with custom CA
- PKCS12 keystores and truststores

### 2. **SASL Authentication**
- SCRAM-SHA-256 for client authentication
- Credentials stored securely in ZooKeeper
- No plaintext passwords in config files
- Dynamic password injection via environment variables

### 3. **Fine-Grained ACLs**
- Topic-level access control
- Role-based permissions (CEO, Manager, Junior)
- Consumer group restrictions
- Cluster operation controls

### 4. **ZooKeeper Security**
- SSL-only connections (port 2281)
- SASL DIGEST-MD5 authentication
- Docker network isolation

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
# Generate CA, broker, ZooKeeper, and client certificates
bash scripts/generate-ssl-certs.sh

# Certificates will be created in ./secrets/ directory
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
# Check ZooKeeper
docker exec zookeeper zkServer.sh status

# Check Kafka brokers
docker exec kafka-broker-1 kafka-broker-api-versions --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties

# View ACLs
docker exec kafka-acl-setup kafka-acls --bootstrap-server kafka-broker-1:29092 \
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

## Troubleshooting

### Brokers won't start

```bash
# Check ZooKeeper logs
docker-compose logs zookeeper

# Check broker logs
docker-compose logs kafka-broker-1

# Common issue: SCRAM credentials not initialized
docker-compose logs kafka-init
```

### Authentication failures

```bash
# Verify SCRAM users in ZooKeeper
docker exec kafka-broker-1 kafka-configs \
  --zookeeper zookeeper:2281 \
  --zk-tls-config-file /tmp/zk-tls.properties \
  --describe \
  --entity-type users

# Check JAAS config
docker exec kafka-broker-1 cat /tmp/kafka_server_jaas.conf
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
├── docker-compose.yml          # Main orchestration file
├── .env                        # Environment variables (git-ignored)
├── .env.example               # Template for .env
├── README.md                  # This file
├── config/
│   ├── kafka_server_jaas.conf # Kafka JAAS template
│   └── zookeeper_jaas.conf    # ZooKeeper JAAS template
├── scripts/
│   ├── generate-ssl-certs.sh  # SSL certificate generator
│   ├── bootstrap-scram-users.sh # SCRAM user initialization
│   └── setup-acls.sh          # ACL configuration
└── secrets/                   # SSL certificates (auto-generated)
```

## Startup Sequence

1. **ZooKeeper** starts with SSL + SASL
2. **kafka-init** bootstraps SCRAM users in ZooKeeper
3. **Kafka Brokers** start with SASL authentication
4. **kafka-acl-setup** configures topic ACLs
5. **Kafka UI** connects for monitoring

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
