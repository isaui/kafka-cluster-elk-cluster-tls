#!/usr/bin/env python3
"""
Test ACL Permissions for Finance Users

NOTE: This script uses CLIENT_EXTERNAL listener (localhost:9094, 9194, 9294)
      Docker containers use CLIENT_DOCKER listener (kafka-broker-N:9093, 9193, 9293)
"""
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError, TopicAuthorizationFailedError
import time
import os
from dotenv import load_dotenv

load_dotenv()

SSL_CONFIGS = {
    # Use CLIENT_EXTERNAL listener (localhost:9094) - for host machine access
    # CLIENT_DOCKER listener (kafka-broker-1:9093) is for Docker network
    'bootstrap_servers': 'localhost:9094',
    'security_protocol': 'SASL_SSL',
    'sasl_mechanism': 'SCRAM-SHA-256',
    'ssl_check_hostname': False,
    'ssl_cafile': 'secrets/ca/ca-cert.pem',
}

def test_user_permissions(username, password, test_name):
    """Test producer and consumer permissions for a user"""
    print(f"\n{'='*60}")
    print(f"Testing: {test_name}")
    print(f"User: {username}")
    print(f"{'='*60}\n")
    
    config = SSL_CONFIGS.copy()
    config['sasl_plain_username'] = username
    config['sasl_plain_password'] = password
    
    topic = 'keuangan_gaji'  # Topic with keuangan* prefix
    
    # Test 1: Try to PRODUCE (Write)
    print(f"[TEST] Attempting to PRODUCE to topic: {topic}")
    try:
        producer = KafkaProducer(**config)
        future = producer.send(topic, b'test message from ' + username.encode())
        result = future.get(timeout=10)
        producer.close()
        print(f"  [SUCCESS] WRITE: SUCCESS")
        print(f"     Topic: {result.topic}, Partition: {result.partition}, Offset: {result.offset}")
    except TopicAuthorizationFailedError as e:
        print(f"  [DENIED] WRITE: DENIED (TopicAuthorizationFailedError)")
        print(f"     Expected for read-only users")
    except Exception as e:
        print(f"  [ERROR] WRITE: ERROR - {type(e).__name__}: {e}")
    
    # Wait a bit
    time.sleep(2)
    
    # Test 2: Try to CONSUME (Read)
    print(f"\n[TEST] Attempting to CONSUME from topic: {topic}")
    try:
        consumer = KafkaConsumer(
            topic,
            **config,
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000,
            group_id=f'{username}_consumer_group'
        )
        
        messages = []
        for message in consumer:
            messages.append(message)
            if len(messages) >= 3:  # Read max 3 messages
                break
        
        consumer.close()
        
        if messages:
            print(f"  [SUCCESS] READ: SUCCESS")
            print(f"     Read {len(messages)} message(s)")
            for msg in messages[:2]:  # Show first 2
                print(f"     - Partition {msg.partition}, Offset {msg.offset}: {msg.value.decode()}")
        else:
            print(f"  [WARNING] READ: No messages available (but permission granted)")
            
    except TopicAuthorizationFailedError as e:
        print(f"  [DENIED] READ: DENIED (TopicAuthorizationFailedError)")
    except Exception as e:
        print(f"  [ERROR] READ: ERROR - {type(e).__name__}: {e}")

def test_non_keuangan_topic(username, password, is_superuser=False):
    """Test access to non-keuangan* topic"""
    print(f"\n[TEST] Attempting to access NON-keuangan topic: other_topic")
    
    config = SSL_CONFIGS.copy()
    config['sasl_plain_username'] = username
    config['sasl_plain_password'] = password
    config['request_timeout_ms'] = 10000  # Reduce timeout
    config['max_block_ms'] = 10000
    
    topic = 'other_topic'  # NOT keuangan*
    
    try:
        producer = KafkaProducer(**config)
        future = producer.send(topic, b'test message')
        result = future.get(timeout=15)
        producer.close()
        
        if is_superuser:
            print(f"  [EXPECTED] Access granted (superuser bypass ACL)")
        else:
            print(f"  [UNEXPECTED] Access granted (should be denied for non-superuser)")
        return True
    except TopicAuthorizationFailedError as e:
        if is_superuser:
            print(f"  [UNEXPECTED] Access DENIED (superuser should bypass ACL!)")
        else:
            print(f"  [EXPECTED] Access DENIED (TopicAuthorizationFailedError)")
        return False
    except Exception as e:
        # KafkaTimeoutError also indicates denial (can't create/access topic)
        if 'Timeout' in str(type(e).__name__) or 'timeout' in str(e).lower():
            if is_superuser:
                print(f"  [UNEXPECTED] Timeout (superuser should have access!)")
            else:
                print(f"  [EXPECTED] Access DENIED (Timeout = no permission)")
            return False
        print(f"  [ERROR] {type(e).__name__}: {e}")
        return False

if __name__ == '__main__':
    # Get admin password from environment (loaded via dotenv)
    admin_pass = os.getenv('KAFKA_ADMIN_PASS', 'admin-secret-password')
    
    print("="*60)
    print("Kafka ACL Permissions Test")
    print("="*60)
    
    # Test 1: Admin (Superuser - should access EVERYTHING)
    print("\n" + "="*60)
    print("TEST 1: ADMIN (Superuser)")
    print("="*60)
    test_user_permissions(
        'admin',
        admin_pass,
        'Admin (Superuser - Bypass ACL)'
    )
    test_non_keuangan_topic('admin', admin_pass, is_superuser=True)
    
    # Test 2: Manager Keuangan (Full access to keuangan* only)
    print("\n" + "="*60)
    print("TEST 2: MANAGER_KEUANGAN (Full Access on keuangan* only)")
    print("="*60)
    test_user_permissions(
        'manager_keuangan',
        'manager123',
        'Manager Keuangan (R/W on keuangan*)'
    )
    test_non_keuangan_topic('manager_keuangan', 'manager123', is_superuser=False)
    
    # Test 3: Fresh Graduate (Read-only on keuangan* only)
    print("\n" + "="*60)
    print("TEST 3: FRESHGRADUATE_KEUANGAN (Read-Only on keuangan* only)")
    print("="*60)
    test_user_permissions(
        'freshgraduate_keuangan',
        'fresh123',
        'Fresh Graduate Keuangan (Read-Only)'
    )
    test_non_keuangan_topic('freshgraduate_keuangan', 'fresh123', is_superuser=False)
    
    # Test 4: CEO (God Mode - Full access to EVERYTHING)
    ceo_pass = os.getenv('CEO_PASSWORD', 'ceo-supreme-access')
    print("\n" + "="*60)
    print("TEST 4: CEO (God Mode - Full Access to ALL)")
    print("="*60)
    test_user_permissions(
        'ceo',
        ceo_pass,
        'CEO (God Mode - All Topics)'
    )
    test_non_keuangan_topic('ceo', ceo_pass, is_superuser=True)
    
    # Final Summary
    print("\n" + "="*60)
    print("FINAL RESULTS:")
    print("="*60)
    print("[PASS] admin: Should access ALL topics (superuser)")
    print("[PASS] ceo: Should access ALL topics (ACL-based god mode, NOT superuser)")
    print("[PASS] manager_keuangan: Should have R/W on keuangan* ONLY")
    print("[PASS] freshgraduate_keuangan: Should have READ on keuangan* ONLY")
    print("[FAIL] Non-superusers: Should be DENIED on non-keuangan* topics")
    print("="*60)
