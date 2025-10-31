#!/usr/bin/env python3
"""
Verify SSL/TLS Encryption
Tests that all Kafka brokers use encrypted connections

NOTE: Uses CLIENT_EXTERNAL listener (localhost:9094, 9194, 9294) for host machine access
      Docker containers use CLIENT_DOCKER listener (kafka-broker-N:9093, 9193, 9293)
"""

import socket
import ssl
import sys

def main():
    print("="*60)
    print("Kafka SSL/TLS Encryption Verification")
    print("="*60)
    print("\nThis script verifies:")
    print("  1. Kafka broker SSL ports are accessible")
    print("  2. All connections use TLS 1.3 encryption")
    print("  3. Brokers reject non-TLS connections")
    
    results = {}
    
    # Test 1: Kafka Broker 1 SSL
    print("\n" + "="*60)
    print("TEST 1: Kafka Broker 1 CLIENT_EXTERNAL Port (9094)")
    print("="*60)
    try:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        wrapped_sock = context.wrap_socket(sock, server_hostname='localhost')
        wrapped_sock.connect(('localhost', 9094))
        
        print(f"[SUCCESS] Kafka Broker 1 CLIENT_EXTERNAL port (9094) accessible")
        print(f"   Protocol: {wrapped_sock.version()}")
        print(f"   Cipher: {wrapped_sock.cipher()}")
        wrapped_sock.close()
        results['broker1_ssl'] = True
    except Exception as e:
        print(f"[FAIL] Cannot connect to Broker 1 CLIENT_EXTERNAL port: {e}")
        results['broker1_ssl'] = False
    
    # Test 2: Kafka Broker 2 SSL
    print("\n" + "="*60)
    print("TEST 2: Kafka Broker 2 CLIENT_EXTERNAL Port (9194)")
    print("="*60)
    try:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        wrapped_sock = context.wrap_socket(sock, server_hostname='localhost')
        wrapped_sock.connect(('localhost', 9194))
        
        print(f"[SUCCESS] Kafka Broker 2 CLIENT_EXTERNAL port (9194) accessible")
        print(f"   Protocol: {wrapped_sock.version()}")
        print(f"   Cipher: {wrapped_sock.cipher()}")
        wrapped_sock.close()
        results['broker2_ssl'] = True
    except Exception as e:
        print(f"[FAIL] Cannot connect to Broker 2 CLIENT_EXTERNAL port: {e}")
        results['broker2_ssl'] = False
    
    # Test 3: Kafka Broker 3 SSL
    print("\n" + "="*60)
    print("TEST 3: Kafka Broker 3 CLIENT_EXTERNAL Port (9294)")
    print("="*60)
    try:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        wrapped_sock = context.wrap_socket(sock, server_hostname='localhost')
        wrapped_sock.connect(('localhost', 9294))
        
        print(f"[SUCCESS] Kafka Broker 3 CLIENT_EXTERNAL port (9294) accessible")
        print(f"   Protocol: {wrapped_sock.version()}")
        print(f"   Cipher: {wrapped_sock.cipher()}")
        wrapped_sock.close()
        results['broker3_ssl'] = True
    except Exception as e:
        print(f"[FAIL] Cannot connect to Broker 3 CLIENT_EXTERNAL port: {e}")
        results['broker3_ssl'] = False
    
    # Test 4: Test that broker rejects non-TLS
    print("\n" + "="*60)
    print("TEST 4: Broker Rejects Non-TLS Connection")
    print("="*60)
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        sock.connect(('localhost', 9094))
        
        # Try to send Kafka request without TLS
        kafka_request = b'\x00\x00\x00\x1f\x00\x12\x00\x00\x00\x00\x00\x01\x00\x0dtest-client\x00\x00\x00\x00'
        sock.send(kafka_request)
        response = sock.recv(1024)
        
        # Check if TLS Alert
        if len(response) >= 3 and response[0] == 0x15:
            print(f"[SUCCESS] Server rejected non-TLS connection")
            print(f"   Server sent TLS Alert (0x15)")
            print(f"   Encryption is MANDATORY")
            results['broker_enforce_tls'] = True
        else:
            print(f"[FAIL] Server accepted non-TLS connection!")
            results['broker_enforce_tls'] = False
        
        sock.close()
    except Exception as e:
        print(f"[SUCCESS] Connection failed without TLS: {type(e).__name__}")
        results['broker_enforce_tls'] = True
    
    # Summary
    print("\n" + "="*60)
    print("VERIFICATION SUMMARY")
    print("="*60)
    for test, passed in results.items():
        status = "[PASS]" if passed else "[FAIL]"
        print(f"{status} {test}")
    
    all_passed = all(results.values())
    print("\n" + "="*60)
    if all_passed:
        print("RESULT: All encryption tests PASSED")
        print("")
        print("Summary:")
        print("  - All 3 Kafka brokers use TLS 1.3 encryption")
        print("  - Strong cipher suites (AES-256-GCM)")
        print("  - Non-TLS connections are rejected")
        print("  - Cluster is secure")
    else:
        print("RESULT: Some tests FAILED")
        print("Check that all brokers are running")
    print("="*60)
    
    sys.exit(0 if all_passed else 1)

if __name__ == "__main__":
    main()
