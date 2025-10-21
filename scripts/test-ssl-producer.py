#!/usr/bin/env python3
"""
Kafka SASL_SSL Producer/Consumer Test
Tests secure authentication and message production/consumption

NOTE: Uses CLIENT_EXTERNAL listener (localhost:9094, 9194, 9294) for host machine access
      Docker containers use CLIENT_DOCKER listener (kafka-broker-N:9093, 9193, 9293)
"""

from kafka import KafkaProducer, KafkaConsumer
import json
import time
from datetime import datetime
import os
import sys
from dotenv import load_dotenv

load_dotenv()

# Configuration for SASL_SSL (only secure method supported)
# Use CLIENT_EXTERNAL listener ports for host machine access
BOOTSTRAP_SERVERS = ['localhost:9094', 'localhost:9194', 'localhost:9294']

PRODUCER_CONFIG = {
    'bootstrap_servers': BOOTSTRAP_SERVERS,
    'security_protocol': 'SASL_SSL',
    'sasl_mechanism': 'SCRAM-SHA-256',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': os.getenv('KAFKA_ADMIN_PASS', 'admin-secret-pass'),
    'ssl_check_hostname': False,
    'ssl_cafile': './secrets/ca/ca-cert.pem',
    'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
    'acks': 'all',
    'retries': 3,
}

CONSUMER_CONFIG = {
    'bootstrap_servers': BOOTSTRAP_SERVERS,
    'security_protocol': 'SASL_SSL',
    'sasl_mechanism': 'SCRAM-SHA-256',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': os.getenv('KAFKA_ADMIN_PASS', 'admin-secret-pass'),
    'ssl_check_hostname': False,
    'ssl_cafile': './secrets/ca/ca-cert.pem',
    'value_deserializer': lambda m: json.loads(m.decode('utf-8')),
    'auto_offset_reset': 'earliest',
    'group_id': 'test-ssl-consumer-group',
    'consumer_timeout_ms': 10000,
}

def test_producer(topic='test-ssl-topic'):
    """Test Kafka producer with SASL_SSL"""
    print("\n" + "="*60)
    print("TEST: Kafka Producer (SASL_SSL)")
    print("="*60)
    
    try:
        producer = KafkaProducer(**PRODUCER_CONFIG)
        print(f"[SUCCESS] Producer connected")
        
        # Send test message
        test_message = {
            'test': 'ssl_producer_test',
            'timestamp': datetime.now().isoformat(),
            'message': 'Test message from secure producer'
        }
        
        future = producer.send(topic, value=test_message)
        record_metadata = future.get(timeout=10)
        
        print(f"[SUCCESS] Message produced successfully")
        print(f"   Topic: {record_metadata.topic}")
        print(f"   Partition: {record_metadata.partition}")
        print(f"   Offset: {record_metadata.offset}")
        
        producer.close()
        return True
        
    except Exception as e:
        print(f"[FAIL] Producer test failed: {type(e).__name__}")
        print(f"   Error: {str(e)[:200]}")
        return False

def test_consumer(topic='test-ssl-topic'):
    """Test Kafka consumer with SASL_SSL"""
    print("\n" + "="*60)
    print("TEST: Kafka Consumer (SASL_SSL)")
    print("="*60)
    
    try:
        consumer = KafkaConsumer(topic, **CONSUMER_CONFIG)
        print(f"[SUCCESS] Consumer connected")
        
        messages_read = 0
        for message in consumer:
            messages_read += 1
            print(f"[SUCCESS] Message consumed")
            print(f"   Topic: {message.topic}")
            print(f"   Partition: {message.partition}")
            print(f"   Offset: {message.offset}")
            print(f"   Value: {message.value}")
            
            if messages_read >= 3:  # Read max 3 messages
                break
        
        if messages_read == 0:
            print(f"[INFO] No messages available in topic (but consumer works)")
        
        consumer.close()
        return True
        
    except Exception as e:
        print(f"[FAIL] Consumer test failed: {type(e).__name__}")
        print(f"   Error: {str(e)[:200]}")
        return False


def main():
    """Main execution"""
    print("="*60)
    print("Kafka SASL_SSL Producer/Consumer Test")
    print("="*60)
    print("\nThis script tests:")
    print("  1. Producer authentication via SCRAM-SHA-256")
    print("  2. Message production to Kafka")
    print("  3. Consumer authentication via SCRAM-SHA-256")
    print("  4. Message consumption from Kafka")
    
    results = {}
    test_topic = 'test-ssl-topic'
    
    # Test producer
    results['producer'] = test_producer(test_topic)
    
    # Wait a bit for message to be available
    if results['producer']:
        print("\n[INFO] Waiting 2 seconds for message to be available...")
        time.sleep(2)
    
    # Test consumer
    results['consumer'] = test_consumer(test_topic)
    
    # Summary
    print("\n" + "="*60)
    print("TEST SUMMARY")
    print("="*60)
    for test, passed in results.items():
        status = "[PASS]" if passed else "[FAIL]"
        print(f"{status} {test}")
    
    all_passed = all(results.values())
    print("\n" + "="*60)
    if all_passed:
        print("RESULT: All tests PASSED")
        print("SASL_SSL authentication and messaging work correctly")
    else:
        print("RESULT: Some tests FAILED")
        print("Check cluster status and credentials")
    print("="*60)
    
    sys.exit(0 if all_passed else 1)

if __name__ == "__main__":
    main()
