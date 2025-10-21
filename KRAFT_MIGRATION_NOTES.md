# Kafka KRaft Migration Notes

## Summary

Your Kafka cluster has been successfully migrated from **ZooKeeper mode** to **KRaft mode** on Confluent Platform 8.1.0.

## What Changed

### 1. ZooKeeper Service
- **Status**: Commented out (lines 4-38 in docker-compose.yml)
- **Why**: KRaft mode replaces ZooKeeper with self-managed metadata quorum

### 2. Kafka Brokers (All 3 brokers)
**New Configuration:**
- **Process Roles**: `broker,controller` (combined mode)
- **Node IDs**: 1, 2, 3
- **Controller Ports**: 19093, 19193, 19293
- **Cluster ID**: `MkU3OEVBNTcwNTJENDM2Qk` (fixed UUID)
- **Authorizer**: Changed from `kafka.security.authorizer.AclAuthorizer` to `org.apache.kafka.metadata.authorizer.StandardAuthorizer`

**Key Environment Variables Added:**
```yaml
KAFKA_PROCESS_ROLES: 'broker,controller'
KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-broker-1:19093,2@kafka-broker-2:19193,3@kafka-broker-3:19293'
KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
KAFKA_SASL_MECHANISM_CONTROLLER_PROTOCOL: SCRAM-SHA-256
CLUSTER_ID: 'MkU3OEVBNTcwNTJENDM2Qk'
```

**Key Environment Variables Removed:**
- All `KAFKA_ZOOKEEPER_*` variables
- `KAFKA_BROKER_ID` (replaced with `KAFKA_NODE_ID`)

### 3. Bootstrap Script
**Old**: `bootstrap-scram-users.sh` (used kafka-configs with ZooKeeper)
**New**: `bootstrap-scram-users-kraft.sh` (uses kafka-storage format with --add-scram)

The new script:
- Formats storage for all 3 brokers
- Adds SCRAM credentials during formatting
- Creates bootstrap.checkpoint files with UserScramCredentialsRecord

**Users Created:**
- `kafka` - Inter-broker communication
- `admin` - Cluster administrator
- `manager_keuangan` - Full access to keuangan* topics
- `freshgraduate_keuangan` - Read-only access to keuangan* topics
- `ceo` - Full access to all topics
- `debezium` - CDC producer
- `connector` - Kafka Connect consumer

### 4. ACL Setup Script
- **File**: `setup-acls.sh`
- **Change**: Added comment explaining KRaft mode
- **Note**: ACL commands remain the same (kafka-acls still works)

### 5. Kafka UI
- Removed ZooKeeper reference
- Updated cluster name to `local-sasl-ssl-kraft`

### 6. Docker Volumes
**Added Named Volumes:**
```yaml
kafka-broker-1-data
kafka-broker-2-data
kafka-broker-3-data
```

## How to Start

### First Time Setup (Clean Start)

1. **Remove old data** (if migrating from ZooKeeper):
   ```powershell
   docker-compose down -v
   ```

2. **Start the cluster**:
   ```powershell
   docker-compose up -d
   ```

The startup sequence:
1. `kafka-init` runs and formats storage for all brokers with SCRAM credentials
2. All 3 brokers start in KRaft mode with controller roles
3. `kafka-acl-setup` configures ACLs
4. Other services start

### Verification

Check broker logs:
```powershell
docker-compose logs kafka-broker-1 | Select-String "KRaft"
docker-compose logs kafka-broker-1 | Select-String "controller"
```

Check cluster status:
```powershell
docker exec -it kafka-broker-1 kafka-metadata quorum --bootstrap-server kafka-broker-1:29092 --command-config /tmp/admin.properties describe --status
```

## Important Notes

### ⚠️ Breaking Changes
1. **Cannot rollback to ZooKeeper** after starting KRaft cluster
2. **Data is not compatible** between ZooKeeper and KRaft modes
3. **New cluster** - This is a fresh start, not a migration of existing data

### Security Configuration
✅ **Broker/Client Traffic**: SASL_SSL with SCRAM-SHA-256 (authenticated + encrypted)
✅ **Controller Traffic**: SSL-only (encrypted, no SASL auth)
✅ **ACL-based authorization** with StandardAuthorizer
✅ **No plaintext listeners** exposed
✅ **Separate internal/external listeners**

**Important Note:** SCRAM authentication is **NOT supported** for KRaft controller listeners (confirmed by Confluent community). Controller uses SSL encryption without SASL authentication, which is acceptable because:
- Controller traffic is internal-only (kafka-network)
- Controller ports are NOT exposed to host machine
- SSL provides encryption for controller communication
- This is a **known limitation** and standard practice in production KRaft deployments

### Architecture
```
┌─────────────────────────────────────────────────┐
│         KRaft Quorum (Controller + Broker)      │
├─────────────────┬─────────────────┬─────────────┤
│  kafka-broker-1 │  kafka-broker-2 │ kafka-broker-3│
│   Node ID: 1    │   Node ID: 2    │   Node ID: 3  │
│   Port: 19093   │   Port: 19193   │   Port: 19293 │
│   (Controller)  │   (Controller)  │   (Controller)│
│                 │                 │               │
│   Port: 29092   │   Port: 29192   │   Port: 29292 │
│   (Internal)    │   (Internal)    │   (Internal)  │
│                 │                 │               │
│   Port: 9093    │   Port: 9193    │   Port: 9293  │
│   (External)    │   (External)    │   (External)  │
└─────────────────┴─────────────────┴───────────────┘
```

## Benefits of KRaft Mode

1. **Simpler Architecture**: No separate ZooKeeper cluster to manage
2. **Faster Failover**: Controller failover is nearly instantaneous
3. **Better Scalability**: Support for millions of partitions
4. **Unified Security**: Single security model for the entire system
5. **Easier Operations**: Single management interface

## Troubleshooting

### If brokers fail to start:
1. Check if storage is already formatted:
   ```powershell
   docker volume ls | Select-String "kafka-broker"
   ```

2. Remove volumes and restart:
   ```powershell
   docker-compose down -v
   docker-compose up -d
   ```

### If SCRAM authentication fails:
- Ensure `kafka-init` completed successfully
- Check that all environment variables in `.env` are set correctly
- Verify bootstrap.checkpoint files exist in broker data directories

## References

- [KRaft Overview - Confluent](https://docs.confluent.io/platform/current/kafka-metadata/kraft.html)
- [SASL/SCRAM with KRaft](https://docs.confluent.io/platform/current/security/authentication/sasl/scram/overview.html)
- [KIP-500: Replace ZooKeeper](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500)

---
**Migration Date**: 2025-10-21
**Confluent Platform Version**: 8.1.0
**Apache Kafka Version**: 4.1
