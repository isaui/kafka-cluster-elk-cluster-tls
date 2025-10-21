# Kafka KRaft Cluster Testing Guide

## 🚀 Quick Start

### 1. Clean Start
```powershell
# Stop and remove all containers and volumes
docker-compose down -v

# Start the cluster
docker-compose up -d
```

### 2. Check Startup Sequence
```powershell
# Watch all logs
docker-compose logs -f

# Or check individual services
docker-compose logs kafka-init        # Should exit with code 0
docker-compose logs kafka-broker-1    # Should show "Kafka Server started"
docker-compose logs kafka-broker-2
docker-compose logs kafka-broker-3
docker-compose logs kafka-acl-setup   # Should exit with code 0
```

---

## ✅ Verification Steps

### 1. Verify KRaft Cluster Status
```powershell
# Check quorum status
docker exec -it kafka-broker-1 bash -c "
kafka-metadata quorum --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/admin.properties describe --status
"
```

**Expected Output:**
```
ClusterId:              MkU3OEVBNTcwNTJENDM2Qk
LeaderId:               1 (or 2 or 3)
LeaderEpoch:            1
HighWatermark:          XXX
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   0
CurrentVoters:          [1,2,3]
CurrentObservers:       []
```

### 2. Verify Broker Status
```powershell
# Check broker logs for successful startup
docker-compose logs kafka-broker-1 | Select-String "Kafka Server started"
docker-compose logs kafka-broker-2 | Select-String "Kafka Server started"
docker-compose logs kafka-broker-3 | Select-String "Kafka Server started"
```

### 3. Verify SCRAM Users
```powershell
# List SCRAM users (as admin)
docker exec -it kafka-broker-1 bash -c "
kafka-configs --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/admin.properties \
  --describe --entity-type users
"
```

**Expected Output:**
```
SCRAM credential configs for user-principal 'admin' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'kafka' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'manager_keuangan' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'freshgraduate_keuangan' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'ceo' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'debezium' are SCRAM-SHA-256=...
SCRAM credential configs for user-principal 'connector' are SCRAM-SHA-256=...
```

### 4. Verify ACLs
```powershell
# List all ACLs
docker exec -it kafka-broker-1 bash -c "
kafka-acls --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/admin.properties \
  --list
"
```

---

## 🧪 Security Testing

### Test 1: Verify Authentication is Required
```powershell
# Try to connect WITHOUT credentials (should fail)
docker exec -it kafka-broker-1 bash -c "
kafka-topics --bootstrap-server kafka-broker-1:29092 --list
"
```

**Expected Result:** ❌ Authentication error

### Test 2: Connect with Admin Credentials
```powershell
# Create admin.properties
$env:KAFKA_ADMIN_PASS = "your-admin-password"

docker exec -it kafka-broker-1 bash -c "
cat > /tmp/test-admin.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"admin\" password=\"$env:KAFKA_ADMIN_PASS\";
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=$env:KAFKA_SSL_PASSWORD
EOF

kafka-topics --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/test-admin.properties \
  --list
"
```

**Expected Result:** ✅ Success (list of topics)

### Test 3: Test ACL Enforcement
```powershell
# Try to create topic with manager_keuangan (should only work for keuangan* topics)

# Should SUCCEED
docker exec -it kafka-broker-1 bash -c "
cat > /tmp/manager.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"manager_keuangan\" password=\"$env:MANAGER_KEUANGAN_PASSWORD\";
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=$env:KAFKA_SSL_PASSWORD
EOF

kafka-topics --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/manager.properties \
  --create --topic keuangan-test --partitions 3 --replication-factor 3
"
```

**Expected Result:** ✅ Topic created

```powershell
# Should FAIL (not keuangan* topic)
docker exec -it kafka-broker-1 bash -c "
kafka-topics --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/manager.properties \
  --create --topic other-topic --partitions 3 --replication-factor 3
"
```

**Expected Result:** ❌ Authorization failed

### Test 4: Test Read-Only User
```powershell
# freshgraduate_keuangan should be able to READ but not WRITE

# Should SUCCEED (read)
docker exec -it kafka-broker-1 bash -c "
cat > /tmp/freshgrad.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"freshgraduate_keuangan\" password=\"$env:FRESHGRADUATE_KEUANGAN_PASSWORD\";
ssl.truststore.location=/etc/kafka/secrets/kafka-broker-1.truststore.p12
ssl.truststore.password=$env:KAFKA_SSL_PASSWORD
EOF

kafka-console-consumer --bootstrap-server kafka-broker-1:29092 \
  --consumer.config /tmp/freshgrad.properties \
  --topic keuangan-test --from-beginning --max-messages 1
"
```

**Expected Result:** ✅ Can read

```powershell
# Should FAIL (write)
docker exec -it kafka-broker-1 bash -c "
kafka-console-producer --bootstrap-server kafka-broker-1:29092 \
  --producer.config /tmp/freshgrad.properties \
  --topic keuangan-test
"
```

**Expected Result:** ❌ Authorization failed

---

## 🔍 Troubleshooting

### Issue: Broker fails to start

**Check 1: kafka-init logs**
```powershell
docker-compose logs kafka-init
```

Look for:
- ✅ "✅ Broker X storage formatted with SCRAM credentials"
- ❌ Any errors during format

**Check 2: Bootstrap checkpoint exists**
```powershell
docker exec -it kafka-broker-1 ls -la /var/lib/kafka/data/
```

Should see: `bootstrap.checkpoint`

**Check 3: SSL certificates**
```powershell
docker exec -it kafka-broker-1 ls -la /etc/kafka/secrets/
```

Should see all `.keystore.p12` and `.truststore.p12` files

---

### Issue: Authentication failed

**Verify JAAS config**
```powershell
docker exec -it kafka-broker-1 cat /tmp/kafka_server_jaas.conf
```

Should contain ScramLoginModule with username "kafka"

**Verify SCRAM users exist**
```powershell
docker exec -it kafka-broker-1 kafka-configs --bootstrap-server kafka-broker-1:29092 \
  --command-config /tmp/admin.properties --describe --entity-type users
```

---

### Issue: Controller authentication errors

**This is EXPECTED if you see:**
```
Authentication failed during authentication due to invalid credentials with SASL mechanism SCRAM-SHA-256
```

**ONLY IF** it's from controller listener (port 19093).

**✅ Solution Applied:** Controller uses SSL-only (not SASL_SSL) per KRaft limitation.

**Verify controller config:**
```powershell
docker exec -it kafka-broker-1 env | Select-String "CONTROLLER"
```

Should show:
```
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL,CONTROLLER:SSL
```

---

## 📊 Health Check Dashboard

Access Kafka UI:
```
http://localhost:8080
```

**Login:**
- Username: From `KAFKA_UI_USERNAME` env var
- Password: From `KAFKA_UI_PASSWORD` env var

**Verify:**
- ✅ 3 brokers visible
- ✅ Topics listed
- ✅ Consumer groups visible
- ✅ No red errors

---

## 🎯 Production Readiness Checklist

- [ ] All 3 brokers started successfully
- [ ] KRaft quorum status shows leader elected
- [ ] SCRAM users created (7 users)
- [ ] ACLs configured correctly
- [ ] SSL certificates valid
- [ ] Authentication enforced (no anonymous access)
- [ ] Authorization enforced (ACL strict mode)
- [ ] Controller ports not exposed to host
- [ ] Kafka UI accessible
- [ ] No persistent errors in logs

---

## 📞 Support Commands

### Restart Cluster
```powershell
docker-compose restart kafka-broker-1 kafka-broker-2 kafka-broker-3
```

### View Specific Service Logs
```powershell
docker-compose logs -f kafka-broker-1
```

### Access Broker Shell
```powershell
docker exec -it kafka-broker-1 bash
```

### Check Volumes
```powershell
docker volume ls | Select-String "kafka"
```

### Clean Restart (DANGER: Deletes all data!)
```powershell
docker-compose down -v
docker-compose up -d
```

---

**Last Updated**: 2025-10-21  
**Kafka Version**: Confluent Platform 8.1.0 (KRaft mode)
