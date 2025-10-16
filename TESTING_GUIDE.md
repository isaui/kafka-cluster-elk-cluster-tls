# Testing Guide - Audit Trail Logging Recovery

Panduan testing untuk experience masalah recovery saat ELK stack down.

## Quick Test Commands

### 1. Start Full Stack

```bash
# Update .env dengan password baru
cp .env.example .env
nano .env

# Generate SSL certificates (jika belum)
bash scripts/generate-ssl-certs.sh

# Start semua service
docker-compose up -d

# Tunggu semua service up (2-3 menit)
docker-compose logs -f
```

### 2. Verify Data Flow

```bash
# Check PostgreSQL data
docker exec postgres psql -U audituser -d auditdb -c "SELECT COUNT(*) FROM audit.user_activities;"

# Check Kafka topics
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties --list | grep -E "db-audit|app-logs"

# Check Elasticsearch indices
curl -u elastic:elastic-secret-pass http://localhost:9200/_cat/indices?v

# Check document count in Elasticsearch
curl -u elastic:elastic-secret-pass http://localhost:9200/audit-*/_count
```

### 3. Monitor Consumer Lag (IMPORTANT!)

```bash
# Check Logstash consumer lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Output example:
# GROUP                    TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# logstash-consumer-group  db-audit.*      0          150             150             0
# logstash-consumer-group  app-logs        0          200             200             0
```

## Test Scenario 1: Normal Flow ✅

**Expected:** Data mengalir lancar dari PostgreSQL → Kafka → Elasticsearch

```bash
# 1. Insert data ke PostgreSQL
docker exec postgres psql -U audituser -d auditdb <<EOF
INSERT INTO audit.user_activities (user_id, action, resource, ip_address) 
VALUES ('testuser', 'TEST_ACTION', '/api/test', '10.0.0.1');
EOF

# 2. Verify di Kafka (tunggu 5 detik)
sleep 5
docker exec kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic db-audit.audit.user_activities \
  --from-beginning \
  --max-messages 1 \
  --command-config /tmp/admin.properties

# 3. Verify di Elasticsearch (tunggu 10 detik)
sleep 10
curl -u elastic:elastic-secret-pass \
  "http://localhost:9200/audit-*/_search?q=testuser&size=1" | jq

# Expected: Data ada di ketiga tempat (PostgreSQL, Kafka, Elasticsearch)
```

## Test Scenario 2: Kafka Down ⚠️

**Expected:** Data di Debezium & app buffer tertahan, resume ketika Kafka up

```bash
# 1. Stop Kafka cluster
docker-compose stop kafka-broker-1 kafka-broker-2 kafka-broker-3

# 2. Insert data ke PostgreSQL (akan tertahan di Debezium)
docker exec postgres psql -U audituser -d auditdb <<EOF
INSERT INTO audit.user_activities (user_id, action, resource) 
VALUES ('user-kafka-down', 'KAFKA_DOWN_TEST', '/api/test');
EOF

# 3. Check Debezium logs (akan error)
docker-compose logs debezium-connect | tail -20

# 4. Start Kafka kembali
docker-compose start kafka-broker-1 kafka-broker-2 kafka-broker-3

# 5. Wait 30 seconds for recovery
sleep 30

# 6. Verify data sampai ke Kafka
docker exec kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic db-audit.audit.user_activities \
  --from-beginning \
  --max-messages 100 \
  --command-config /tmp/admin.properties | grep "user-kafka-down"

# Expected: Data eventually masuk ke Kafka setelah reconnect
```

## Test Scenario 3: ELK Down 🔥 (AKAN NGADAT!)

**Expected:** Logstash hang, consumer lag naik, offset stuck

### Phase 1: Stop Elasticsearch

```bash
# 1. Check initial consumer lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Note: LAG column value (should be 0 or small)

# 2. Stop Elasticsearch
docker-compose stop elasticsearch

# 3. Tunggu 30 detik, insert data baru ke PostgreSQL
sleep 30
docker exec postgres psql -U audituser -d auditdb <<EOF
INSERT INTO audit.user_activities (user_id, action, resource) 
VALUES ('user-elk-down-1', 'ELK_DOWN_TEST', '/api/test');
INSERT INTO audit.user_activities (user_id, action, resource) 
VALUES ('user-elk-down-2', 'ELK_DOWN_TEST', '/api/test');
INSERT INTO audit.user_activities (user_id, action, resource) 
VALUES ('user-elk-down-3', 'ELK_DOWN_TEST', '/api/test');
EOF
```

### Phase 2: Observe Problems

```bash
# 4. Check Logstash logs (akan penuh error!)
docker-compose logs --tail=50 logstash

# Expected errors:
# - "Connection refused" to Elasticsearch
# - "Failed to execute action"
# - Retry attempts

# 5. Check consumer lag (AKAN NAIK TERUS!)
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Expected: LAG column increasing (50, 100, 150...)

# 6. Check Logstash memory usage
docker stats logstash --no-stream

# Expected: Memory usage increasing

# 7. Verify data ada di Kafka tapi tidak di ES
docker exec kafka-broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic db-audit.audit.user_activities \
  --from-beginning \
  --command-config /tmp/admin.properties | grep "user-elk-down"

# Data ADA di Kafka

curl -u elastic:elastic-secret-pass \
  "http://localhost:9200/audit-*/_search?q=user-elk-down" 2>/dev/null

# Data TIDAK ADA di Elasticsearch (connection refused)
```

### Phase 3: Start Elasticsearch & Observe Recovery

```bash
# 8. Start Elasticsearch
docker-compose start elasticsearch

# 9. Wait for Elasticsearch healthy (2-3 menit)
docker-compose logs -f elasticsearch

# Wait until you see: "Cluster health status changed from [RED] to [GREEN]"

# 10. Check Logstash behavior (MASALAH!)
docker-compose logs --tail=100 logstash

# PROBLEM YANG AKAN TERJADI:
# ❌ Logstash masih retry message yang sama
# ❌ Offset stuck karena auto-commit sebelum ES success
# ❌ Consumer lag tidak turun otomatis
# ❌ Perlu restart manual!

# 11. Check consumer lag (MASIH TINGGI!)
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Expected: LAG masih tinggi, tidak auto-recover
```

### Phase 4: Manual Recovery (Proof of Problem!)

```bash
# 12. Force restart Logstash untuk reset offset
docker-compose restart logstash

# Wait 30 seconds
sleep 30

# 13. Check consumer lag again
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# Expected: LAG turun, tapi data masih re-process dari awal

# 14. Verify data akhirnya masuk ke Elasticsearch
sleep 60
curl -u elastic:elastic-secret-pass \
  "http://localhost:9200/audit-*/_search?q=user-elk-down&size=10" | jq

# Expected: Data ada, tapi dengan delay panjang
```

## Key Problems to Observe

### Problem 1: Infinite Retry
```bash
# Monitor Logstash logs
docker-compose logs -f logstash

# You will see endless:
# [WARN] Attempted to send a bulk request but Elasticsearch is not available
# [ERROR] Connection refused
# Retrying... (no limit!)
```

### Problem 2: Consumer Offset Stuck
```bash
# Compare offset before and after ES down
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --describe --group logstash-consumer-group

# CURRENT-OFFSET tidak bergerak meski LOG-END-OFFSET naik
# LAG = LOG-END-OFFSET - CURRENT-OFFSET (increasing!)
```

### Problem 3: Memory Leak
```bash
# Monitor memory real-time
watch -n 5 'docker stats logstash --no-stream'

# Memory usage naik terus selama ES down
```

### Problem 4: No Auto-Recovery
```bash
# After ES up, system tidak auto-recover
# Need manual intervention:
docker-compose restart logstash

# OR reset consumer group offset:
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:9093 \
  --command-config /tmp/admin.properties \
  --group logstash-consumer-group \
  --reset-offsets --to-earliest --all-topics --execute
```

## Monitoring Dashboard

### Real-time Monitoring Script

Buat file `monitor.sh`:

```bash
#!/bin/bash

while true; do
  clear
  echo "==================================="
  echo "Audit Trail Logging - Monitor"
  echo "==================================="
  echo ""
  
  echo ">> CONSUMER LAG:"
  docker exec kafka-broker-1 kafka-consumer-groups \
    --bootstrap-server localhost:9093 \
    --command-config /tmp/admin.properties \
    --describe --group logstash-consumer-group 2>/dev/null | grep -E "GROUP|logstash"
  
  echo ""
  echo ">> LOGSTASH MEMORY:"
  docker stats logstash --no-stream | tail -n 1
  
  echo ""
  echo ">> ELASTICSEARCH STATUS:"
  curl -s -u elastic:elastic-secret-pass http://localhost:9200/_cluster/health | jq -r '. | "Status: \(.status) | Nodes: \(.number_of_nodes)"'
  
  echo ""
  echo ">> DOCUMENT COUNT:"
  curl -s -u elastic:elastic-secret-pass http://localhost:9200/audit-*/_count | jq -r '.count // "No data"'
  
  echo ""
  echo "Press Ctrl+C to exit..."
  sleep 5
done
```

Run monitoring:
```bash
bash monitor.sh
```

## Expected Results Summary

| Scenario | Kafka | Logstash | Elasticsearch | Recovery |
|----------|-------|----------|---------------|----------|
| Normal | ✅ OK | ✅ OK | ✅ OK | N/A |
| Kafka Down | ❌ Down | ⚠️ Cannot send | ⚠️ No data | ✅ Auto after Kafka up |
| ELK Down | ✅ OK | ❌ Stuck/Hang | ❌ Down | ❌ Need manual restart |

## Proof of Concept Checklist

Setelah testing, Anda harus bisa buktikan:

- [ ] Data dari PostgreSQL masuk Kafka via Debezium
- [ ] Data dari app-log-simulator masuk Kafka
- [ ] Logstash consume dari Kafka dan kirim ke Elasticsearch
- [ ] Kibana bisa visualize data dari Elasticsearch
- [ ] Saat Kafka down → data tertahan, auto-recover setelah up
- [ ] Saat ELK down → Logstash hang, consumer lag naik
- [ ] Saat ELK up kembali → sistem TIDAK auto-recover
- [ ] Perlu restart manual Logstash untuk recovery

## Next: Improvement Phase

Setelah experience masalah di atas, baru implement improvement:

1. Disable auto-commit di Logstash
2. Add timeout untuk Elasticsearch output
3. Configure retry limit
4. Enable Dead Letter Queue
5. Add circuit breaker

**Tapi JANGAN dulu!** Experience problem dulu biar paham root cause-nya.

---

**Ready to test?** `docker-compose up -d` 🚀
