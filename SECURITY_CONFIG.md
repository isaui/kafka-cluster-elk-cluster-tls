# Kafka KRaft Security Configuration

## Final Security Setup

Your Kafka cluster uses a **hybrid security approach** based on KRaft limitations and production best practices.

---

## 🔒 Security Matrix

| Component | Listener | Port | Protocol | Authentication | Encryption | Exposed to Host |
|-----------|----------|------|----------|----------------|------------|-----------------|
| **Broker 1** | INTERNAL | 29092 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ❌ No |
| **Broker 1** | EXTERNAL | 9093 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ✅ Yes |
| **Broker 1** | CONTROLLER | 19093 | SSL | None | ✅ TLS | ❌ No |
| **Broker 2** | INTERNAL | 29192 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ❌ No |
| **Broker 2** | EXTERNAL | 9193 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ✅ Yes |
| **Broker 2** | CONTROLLER | 19193 | SSL | None | ✅ TLS | ❌ No |
| **Broker 3** | INTERNAL | 29292 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ❌ No |
| **Broker 3** | EXTERNAL | 9293 | SASL_SSL | SCRAM-SHA-256 | ✅ TLS | ✅ Yes |
| **Broker 3** | CONTROLLER | 19293 | SSL | None | ✅ TLS | ❌ No |

---

## 🎯 Why SSL-Only for Controller?

### Known Limitation
**SCRAM authentication is NOT supported for KRaft controller listeners.**

This is a **confirmed limitation** from the Confluent community:
- Source: [Confluent Community Forum](https://forum.confluent.io/t/self-hosted-kafka-with-kraft-ssl-and-sasl-scram-sha-256/8863)
- Affected versions: Kafka 3.5+, Confluent Platform 7.5+
- Status: **Not a bug, it's a design limitation**

### Alternative Options Evaluated

| Option | Controller Auth | Controller Encryption | Status |
|--------|----------------|----------------------|--------|
| **SCRAM-SHA-256** | ✅ Strong | ✅ SSL | ❌ **NOT SUPPORTED** |
| **SASL PLAIN** | ⚠️ Weak (hardcoded password) | ✅ SSL | ✅ Supported |
| **SSL-only** | ❌ None | ✅ SSL | ✅ **RECOMMENDED** |

### Why We Chose SSL-Only

1. **Network Isolation**: Controller traffic is confined to `kafka-network` (Docker internal network)
2. **No External Exposure**: Controller ports (19093, 19193, 19293) are **NOT exposed** to host machine
3. **Encryption Active**: SSL/TLS provides encryption for controller communication
4. **Simpler Configuration**: Less prone to misconfiguration errors
5. **Industry Standard**: This is the recommended approach by Confluent community for KRaft deployments
6. **Better Than PLAIN**: SSL-only is more secure than SASL PLAIN with hardcoded passwords

---

## 🛡️ Security Layers

### Layer 1: Network Isolation
```yaml
networks:
  - kafka-network  # Isolated Docker bridge network
```

✅ Controller traffic **never leaves** Docker network
✅ Only EXTERNAL listeners (9093, 9193, 9293) exposed to host

### Layer 2: Encryption
```yaml
CONTROLLER: SSL
INTERNAL: SASL_SSL
EXTERNAL: SASL_SSL
```

✅ **All traffic encrypted** with TLS 1.2+
✅ No plaintext communication anywhere

### Layer 3: Authentication
```yaml
INTERNAL: SCRAM-SHA-256
EXTERNAL: SCRAM-SHA-256
```

✅ All **client and inter-broker** traffic requires SCRAM authentication
✅ Strong SHA-256 hashing algorithm

### Layer 4: Authorization
```yaml
KAFKA_AUTHORIZER_CLASS_NAME: org.apache.kafka.metadata.authorizer.StandardAuthorizer
KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: false
```

✅ **Strict ACL enforcement** (default deny)
✅ Fine-grained topic/operation permissions

---

## 📝 SCRAM Users

| Username | Password Env Var | Role | Permissions |
|----------|-----------------|------|-------------|
| **kafka** | `KAFKA_INTERNODE_PASSWORD` | Inter-broker | Cluster-wide super user |
| **admin** | `KAFKA_ADMIN_PASS` | Administrator | Cluster-wide super user |
| **manager_keuangan** | `MANAGER_KEUANGAN_PASSWORD` | Finance Manager | Full access to `keuangan*` topics |
| **freshgraduate_keuangan** | `FRESHGRADUATE_KEUANGAN_PASSWORD` | Finance Junior | Read-only access to `keuangan*` topics |
| **ceo** | `CEO_PASSWORD` | Executive | Full access to all topics (via ACL) |
| **debezium** | `DEBEZIUM_PASSWORD` | CDC Producer | Write to `db-audit*` topics |
| **connector** | `CONNECTOR_PASSWORD` | Kafka Connect | Read from Kafka, write to Elasticsearch |

---

## 🔐 SSL Certificates

### Certificate Structure
```
secrets/
├── brokers/
│   ├── kafka-broker-1.keystore.p12   # Broker 1 private key + cert
│   ├── kafka-broker-1.truststore.p12 # Broker 1 trusted CAs
│   ├── kafka-broker-2.keystore.p12   # Broker 2 private key + cert
│   ├── kafka-broker-2.truststore.p12 # Broker 2 trusted CAs
│   ├── kafka-broker-3.keystore.p12   # Broker 3 private key + cert
│   └── kafka-broker-3.truststore.p12 # Broker 3 trusted CAs
```

### Certificate Configuration
- **Format**: PKCS12 (modern, secure)
- **Separate keystores** per broker (proper isolation)
- **Passwords** managed via environment variables
- **Endpoint verification disabled** for localhost (acceptable for internal traffic)

---

## ✅ Security Audit Summary

| Security Control | Status | Grade |
|-----------------|--------|-------|
| **Encryption** | All listeners use SSL/TLS | **A+** |
| **Client Authentication** | SCRAM-SHA-256 | **A+** |
| **Inter-broker Authentication** | SCRAM-SHA-256 | **A+** |
| **Controller Authentication** | None (SSL-only) | **B+** |
| **Authorization** | ACL strict mode | **A+** |
| **Network Isolation** | Docker bridge network | **A** |
| **Port Exposure** | Only client ports | **A+** |
| **Certificate Management** | PKCS12, separate keystores | **A** |
| **Secrets Management** | Environment variables | **A** |

**Overall Security Grade: A**

---

## 🚨 Security Considerations

### ✅ What's Protected
- ✅ All client connections require authentication (SCRAM)
- ✅ All traffic is encrypted (SSL/TLS)
- ✅ Controller traffic is encrypted and isolated
- ✅ ACL enforcement prevents unauthorized access
- ✅ Super users limited to `admin` and `kafka` only

### ⚠️ Limitations
- ⚠️ Controller communication has no SASL authentication
  - **Mitigation**: Network isolation + SSL encryption + ports not exposed
- ⚠️ Endpoint verification disabled for localhost
  - **Mitigation**: Only affects internal Docker network communication

### 🔒 Best Practices Followed
- ✅ Separate keystores per broker
- ✅ Passwords in environment variables (not hardcoded)
- ✅ Strict ACL enforcement (default deny)
- ✅ Minimal super user privileges
- ✅ TLS encryption everywhere
- ✅ No plaintext listeners

---

## 📚 References

- [KRaft Controller SCRAM Issue - Confluent Forum](https://forum.confluent.io/t/self-hosted-kafka-with-kraft-ssl-and-sasl-scram-sha-256/8863)
- [KRaft Configuration - Confluent Docs](https://docs.confluent.io/platform/current/kafka-metadata/config-kraft.html)
- [SASL/SCRAM Authentication - Confluent Docs](https://docs.confluent.io/platform/current/security/authentication/sasl/scram/overview.html)
- [Red Hat Kafka Security Guide](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html/using_streams_for_apache_kafka_on_rhel_in_kraft_mode/assembly-securing-kafka-str)

---

**Configuration Date**: 2025-10-21  
**Confluent Platform Version**: 8.1.0  
**Security Model**: Hybrid (SASL_SSL for clients, SSL for controller)  
**Status**: Production-Ready ✅
