#!/usr/bin/env python3
"""
Database Data Generator
Simulates database activity by randomly inserting data into PostgreSQL tables
This triggers Debezium CDC to capture changes and send to Kafka
"""

import os
import sys
import time
import random
from datetime import datetime
import psycopg2
from psycopg2.extras import Json

# PostgreSQL configuration
DB_HOST = os.getenv('DB_HOST', 'localhost')
DB_PORT = os.getenv('DB_PORT', '5432')
DB_NAME = os.getenv('POSTGRES_DB', 'auditdb')
DB_USER = os.getenv('POSTGRES_USER', 'audituser')
DB_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'auditpass123')

# Data templates
USERS = ['user001', 'user002', 'user003', 'user004', 'user005', 'admin', 'guest', 'manager', 'developer', 'analyst']

ACTIONS = [
    'LOGIN', 'LOGOUT', 'VIEW', 'CREATE', 'UPDATE', 'DELETE', 
    'DOWNLOAD', 'UPLOAD', 'EXPORT', 'IMPORT', 'SEARCH', 'FILTER'
]

RESOURCES = [
    '/api/auth/login', '/api/auth/logout', '/api/dashboard', '/api/reports', 
    '/api/users', '/api/settings', '/api/profile', '/api/data/export',
    '/api/admin/users', '/api/admin/logs', '/api/analytics', '/api/billing'
]

TRANSACTION_STATUSES = ['SUCCESS', 'PENDING', 'FAILED', 'CANCELLED', 'REFUNDED']
CURRENCIES = ['USD', 'EUR', 'GBP', 'JPY', 'IDR']

EVENT_TYPES = [
    'STARTUP', 'SHUTDOWN', 'DATABASE_CONNECTION', 'CACHE_HIT', 'CACHE_MISS',
    'API_ERROR', 'AUTH_ERROR', 'RATE_LIMIT', 'BACKUP_SUCCESS', 'BACKUP_FAILED'
]

SEVERITIES = ['INFO', 'WARN', 'ERROR', 'CRITICAL']

SOURCES = [
    'app-server-1', 'app-server-2', 'app-server-3', 
    'worker-1', 'worker-2', 'api-gateway', 'auth-service'
]

def create_connection():
    """Create PostgreSQL database connection with retry logic"""
    max_retries = 30
    retry_delay = 5
    
    for attempt in range(1, max_retries + 1):
        try:
            print(f"[INFO] Attempting to connect to PostgreSQL... (Attempt {attempt}/{max_retries})")
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
                connect_timeout=10
            )
            print(f"[SUCCESS] Connected to PostgreSQL: {DB_HOST}:{DB_PORT}/{DB_NAME}")
            return conn
        except Exception as e:
            print(f"[ERROR] Failed to connect to PostgreSQL: {e}")
            if attempt < max_retries:
                print(f"[INFO] Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print(f"[FATAL] Max retries reached. Exiting.")
                sys.exit(1)

def generate_user_activity():
    """Generate random user activity data"""
    user_id = random.choice(USERS)
    action = random.choice(ACTIONS)
    resource = random.choice(RESOURCES)
    ip_address = f"{random.randint(10, 192)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"
    user_agent = random.choice([
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Safari/537.36',
        'Mozilla/5.0 (X11; Linux x86_64) Firefox/120.0',
        'Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) Mobile'
    ])
    metadata = {
        'device': random.choice(['desktop', 'mobile', 'tablet']),
        'browser': random.choice(['chrome', 'firefox', 'safari', 'edge']),
        'session_id': f"sess_{random.randint(100000, 999999)}"
    }
    
    return {
        'user_id': user_id,
        'action': action,
        'resource': resource,
        'ip_address': ip_address,
        'user_agent': user_agent,
        'metadata': metadata
    }

def generate_transaction():
    """Generate random transaction data"""
    transaction_id = f"TXN{random.randint(10000, 99999)}"
    user_id = random.choice(USERS)
    amount = round(random.uniform(10.0, 5000.0), 2)
    currency = random.choice(CURRENCIES)
    status = random.choice(TRANSACTION_STATUSES)
    
    return {
        'transaction_id': transaction_id,
        'user_id': user_id,
        'amount': amount,
        'currency': currency,
        'status': status
    }

def generate_system_event():
    """Generate random system event data"""
    event_type = random.choice(EVENT_TYPES)
    severity = random.choice(SEVERITIES)
    messages = {
        'INFO': [
            f'Service started successfully',
            f'Connection established to database',
            f'Cache refreshed: {random.randint(100, 5000)} entries',
            f'Scheduled job completed in {random.randint(1, 100)}ms'
        ],
        'WARN': [
            f'High memory usage: {random.randint(70, 95)}%',
            f'Slow query detected: {random.randint(1000, 5000)}ms',
            f'Rate limit approaching for client {random.choice(USERS)}',
            f'Disk usage above threshold: {random.randint(80, 95)}%'
        ],
        'ERROR': [
            f'Failed to connect to external API',
            f'Database query timeout after {random.randint(5, 30)}s',
            f'Authentication failed for user {random.choice(USERS)}',
            f'Failed to process message: Invalid format'
        ],
        'CRITICAL': [
            f'Database connection pool exhausted',
            f'Service unresponsive for {random.randint(10, 60)}s',
            f'Out of memory error',
            f'Critical security violation detected'
        ]
    }
    message = random.choice(messages[severity])
    source = random.choice(SOURCES)
    
    return {
        'event_type': event_type,
        'severity': severity,
        'message': message,
        'source': source
    }

def insert_data(conn, interval=2):
    """Continuously insert random data into PostgreSQL tables"""
    print(f"[INFO] Starting database data generator...")
    print(f"[INFO] Interval: {interval}s")
    print(f"[INFO] Press Ctrl+C to stop")
    print("-" * 60)
    
    insert_count = 0
    
    try:
        cursor = conn.cursor()
        
        while True:
            # Randomly choose which table to insert
            table_choice = random.choice(['user_activities', 'transaction_logs', 'system_events'])
            
            try:
                if table_choice == 'user_activities':
                    data = generate_user_activity()
                    cursor.execute("""
                        INSERT INTO audit.user_activities (user_id, action, resource, ip_address, user_agent, metadata)
                        VALUES (%(user_id)s, %(action)s, %(resource)s, %(ip_address)s, %(user_agent)s, %(metadata)s)
                        RETURNING id
                    """, {**data, 'metadata': Json(data['metadata'])})
                    
                    row_id = cursor.fetchone()[0]
                    conn.commit()
                    insert_count += 1
                    
                    print(f"[{insert_count}] [USER_ACTIVITY] {data['user_id']} {data['action']} {data['resource']}")
                    print(f"     → Table: user_activities, ID: {row_id}")
                
                elif table_choice == 'transaction_logs':
                    data = generate_transaction()
                    cursor.execute("""
                        INSERT INTO audit.transaction_logs (transaction_id, user_id, amount, currency, status)
                        VALUES (%(transaction_id)s, %(user_id)s, %(amount)s, %(currency)s, %(status)s)
                        RETURNING id
                    """, data)
                    
                    row_id = cursor.fetchone()[0]
                    conn.commit()
                    insert_count += 1
                    
                    print(f"[{insert_count}] [TRANSACTION] {data['transaction_id']} {data['amount']} {data['currency']} - {data['status']}")
                    print(f"     → Table: transaction_logs, ID: {row_id}")
                
                elif table_choice == 'system_events':
                    data = generate_system_event()
                    cursor.execute("""
                        INSERT INTO audit.system_events (event_type, severity, message, source)
                        VALUES (%(event_type)s, %(severity)s, %(message)s, %(source)s)
                        RETURNING id
                    """, data)
                    
                    row_id = cursor.fetchone()[0]
                    conn.commit()
                    insert_count += 1
                    
                    print(f"[{insert_count}] [SYSTEM_EVENT] [{data['severity']}] {data['event_type']}: {data['message']}")
                    print(f"     → Table: system_events, ID: {row_id}")
                
            except Exception as e:
                print(f"[ERROR] Failed to insert data: {e}")
                conn.rollback()
            
            time.sleep(interval)
    
    except KeyboardInterrupt:
        print("\n[INFO] Stopping database data generator...")
    finally:
        cursor.close()
        print(f"[INFO] Total records inserted: {insert_count}")

def main():
    """Main function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Database Data Generator')
    parser.add_argument('--interval', type=float, default=2.0, help='Interval between inserts (seconds)')
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("Database Data Generator")
    print("=" * 60)
    
    conn = create_connection()
    insert_data(conn, interval=args.interval)
    conn.close()

if __name__ == '__main__':
    main()
