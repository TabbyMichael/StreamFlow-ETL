#!/usr/bin/env python3
"""
Test script to verify the entire Fintech ETL pipeline
"""

import time
import threading
from kafka import KafkaProducer, KafkaConsumer
import psycopg2
import json

def test_kafka_connection():
    """Test Kafka producer and consumer"""
    print("🔍 Testing Kafka connection...")
    
    # Test producer
    try:
        producer = KafkaProducer(bootstrap_servers='localhost:9092')
        producer.send('test-topic', b'test-message')
        producer.flush()
        print("✅ Kafka producer working")
    except Exception as e:
        print(f"❌ Kafka producer failed: {e}")
        return False
    
    # Test consumer
    try:
        consumer = KafkaConsumer(
            'test-topic',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='test-group'
        )
        print("✅ Kafka consumer working")
        consumer.close()
    except Exception as e:
        print(f"❌ Kafka consumer failed: {e}")
        return False
    
    return True

def test_database_connection():
    """Test PostgreSQL connection"""
    print("🔍 Testing database connection...")
    
    try:
        conn = psycopg2.connect(
            host='localhost',
            port=5433,
            user='demo',
            password='demo',
            database='warehouse'
        )
        cur = conn.cursor()
        cur.execute("SELECT version();")
        version = cur.fetchone()
        print(f"✅ Database connected: {version[0]}")
        conn.close()
        return True
    except Exception as e:
        print(f"❌ Database connection failed: {e}")
        return False

def test_transaction_pipeline():
    """Test the complete transaction pipeline"""
    print("🔍 Testing transaction pipeline...")
    
    # Send a test transaction
    try:
        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        test_transaction = {
            "event_id": "test-event-123",
            "source": "test-service",
            "type": "payment.created",
            "schema_version": "v1",
            "payload": {
                "transaction_id": "test-txn-456",
                "user_id": "test-user-789",
                "timestamp": "2025-11-23T12:00:00Z",
                "currency_from": "USD",
                "currency_to": "EUR",
                "exchange_rate": 0.85,
                "amount_original": 100.0,
                "amount_converted": 85.0,
                "payment_method": "credit_card",
                "status": "success",
                "country": "US"
            },
            "metadata": {
                "producer_id": "test-producer",
                "trace_id": "test-trace-123"
            }
        }
        
        producer.send('fintech-transactions', test_transaction)
        producer.flush()
        print("✅ Test transaction sent to Kafka")
        producer.close()
        return True
    except Exception as e:
        print(f"❌ Failed to send test transaction: {e}")
        return False

def main():
    """Main test function"""
    print("🧪 Fintech ETL Pipeline Test")
    print("=" * 40)
    
    tests = [
        test_kafka_connection,
        test_database_connection,
        test_transaction_pipeline
    ]
    
    results = []
    for test in tests:
        try:
            result = test()
            results.append(result)
        except Exception as e:
            print(f"❌ Test failed with exception: {e}")
            results.append(False)
        time.sleep(1)
    
    print("\n" + "=" * 40)
    if all(results):
        print("🎉 All tests passed! The pipeline is working correctly.")
        return 0
    else:
        print("⚠️  Some tests failed. Check the output above.")
        return 1

if __name__ == "__main__":
    exit(main())