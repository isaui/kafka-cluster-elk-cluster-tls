#!/usr/bin/env python3
"""
Application Log Simulator
Simulates application logs being sent to Kafka topic 'app-logs'
"""

import os
import sys
import time
import json
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Kafka configuration
KAFKA_BROKERS = os.getenv('KAFKA_BROKERS', 'localhost:9093').split(',')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'app-logs')
KAFKA_USER = os.getenv('KAFKA_USER', 'ceo')
KAFKA_PASSWORD = os.getenv('KAFKA_PASSWORD', 'ceo-supreme-access')
KAFKA_SSL_PASSWORD = os.getenv('KAFKA_SSL_PASSWORD', 'kafka-secret')
KAFKA_CA_CERT = os.getenv('KAFKA_CA_CERT', './secrets/ca/ca-cert.pem')  # Default: host path

# Log templates
LOG_TEMPLATES = [
    {
        'level': 'INFO',
        'messages': [
            'User {} logged in successfully',
            'API request processed: {} ms',
            'Cache hit for key: {}',
            'Background job completed: {}',
            'Database query executed: {} rows affected'
        ]
    },
    {
        'level': 'WARN',
        'messages': [
            'High memory usage detected: {}%',
            'Slow query detected: {} ms',
            'Rate limit approaching for user: {}',
            'Cache miss for key: {}',
            'Retry attempt {} for failed operation'
        ]
    },
    {
        'level': 'ERROR',
        'messages': [
            'Failed to connect to database: {}',
            'API call failed with status code: {}',
            'Validation error: {}',
            'Timeout waiting for response: {}',
            'Failed to process payment: {}'
        ]
    }
]

USERS = ['user001', 'user002', 'user003', 'admin', 'guest']
SERVICES = ['auth-service', 'api-gateway', 'payment-service', 'notification-service', 'user-service']

def create_producer():
    """Create Kafka producer with SASL_SSL configuration"""
    max_retries = 30
    retry_delay = 5
    
    for attempt in range(1, max_retries + 1):
        try:
            print(f"🔧 [KAFKA] Attempting to connect to Kafka... (Attempt {attempt}/{max_retries})")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS,
                security_protocol='SASL_SSL',
                sasl_mechanism='SCRAM-SHA-256',
                sasl_plain_username=KAFKA_USER,
                sasl_plain_password=KAFKA_PASSWORD,
                ssl_check_hostname=False,
                ssl_cafile=KAFKA_CA_CERT,  # Path from env var
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                api_version_auto_timeout_ms=30000,
                request_timeout_ms=30000,
                connections_max_idle_ms=60000
            )
            print(f"✅ [KAFKA] Connected to Kafka: {KAFKA_BROKERS}")
            return producer
        except Exception as e:
            print(f"❌ [KAFKA ERROR] Failed to create Kafka producer: {e}")
            if attempt < max_retries:
                print(f"🔧 [KAFKA] Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print(f"💀 [KAFKA FATAL] Max retries reached. Exiting.")
                sys.exit(1)

def generate_log_message():
    """Generate random log message"""
    log_template = random.choice(LOG_TEMPLATES)
    level = log_template['level']
    message_template = random.choice(log_template['messages'])
    
    # Generate random values for placeholders
    values = [
        random.choice(USERS),
        random.randint(10, 5000),
        f"cache_key_{random.randint(1000, 9999)}",
        f"job_{random.randint(1, 100)}",
        random.randint(1, 100)
    ]
    
    message = message_template.format(random.choice(values))
    
    log_entry = {
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'level': level,
        'message': message,
        'service': random.choice(SERVICES),
        'user_id': random.choice(USERS),
        'trace_id': f"trace-{random.randint(100000, 999999)}",
        'environment': 'production'
    }
    
    return log_entry

def send_logs(producer, interval=2, count=None):
    """Send logs to Kafka topic"""
    print(f"🔧 [KAFKA] Starting log simulator...")
    print(f"🔧 [KAFKA] Topic: {KAFKA_TOPIC}")
    print(f"🔧 [KAFKA] Interval: {interval}s")
    print(f"🔧 [KAFKA] Press Ctrl+C to stop")
    print("-" * 60)
    
    sent_count = 0
    sequence_number = 0  # Independent counter to detect data loss
    
    try:
        while True:
            if count and sent_count >= count:
                break
            
            log_message = generate_log_message()
            
            # Assign next sequence number
            sequence_number += 1
            log_message['sequence'] = sequence_number
            log_message['producer_id'] = 'app-log-simulator'
            
            # Send to Kafka
            future = producer.send(
                KAFKA_TOPIC,
                key=log_message['service'],
                value=log_message
            )
            
            try:
                record_metadata = future.get(timeout=10)
                sent_count += 1
                
                # Simulated app log (fake log yang dikirim ke Kafka)
                level_emoji = {'INFO': 'ℹ️', 'WARN': '⚠️', 'ERROR': '🔴'}
                emoji = level_emoji.get(log_message['level'], '📝')
                print(f"📤 [{sent_count}] {emoji} APP-LOG [{log_message['level']}] {log_message['service']}: {log_message['message']}")
                print(f"     ✓ Sent to Kafka → Seq: {log_message['sequence']}, Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")
                
            except KafkaError as e:
                # Rollback sequence if send failed (so gap = data loss, not send failure)
                sequence_number -= 1
                print(f"❌ [KAFKA ERROR] Failed to send message to Kafka: {e}")
            
            time.sleep(interval)
            
    except KeyboardInterrupt:
        print("\n🛑 [KAFKA] Stopping log simulator...")
    finally:
        producer.flush()
        producer.close()
        print(f"📊 [KAFKA] Total logs sent: {sent_count}")

def main():
    """Main function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Application Log Simulator')
    parser.add_argument('--interval', type=float, default=2.0, help='Interval between logs (seconds)')
    parser.add_argument('--count', type=int, default=None, help='Number of logs to send (default: infinite)')
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("Application Log Simulator")
    print("=" * 60)
    
    producer = create_producer()
    send_logs(producer, interval=args.interval, count=args.count)

if __name__ == '__main__':
    main()
