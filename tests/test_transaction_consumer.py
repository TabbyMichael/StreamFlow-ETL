#!/usr/bin/env python3
"""
Unit tests for Transaction Consumer
"""

import unittest
import json
import uuid
from datetime import datetime
import sys
import os

# Add parent directory to path to import consumer module
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

try:
    from streaming.consumers.transaction_consumer import TransactionConsumer
except ImportError:
    TransactionConsumer = None

class MockMessage:
    """Mock Kafka message for testing"""
    def __init__(self, value):
        self.value = value
        self.offset = 0

class TestTransactionConsumer(unittest.TestCase):
    
    def setUp(self):
        """Set up test fixtures"""
        if TransactionConsumer is not None:
            try:
                self.consumer = TransactionConsumer()
            except Exception:
                self.consumer = None
    
    def test_consumer_initialization(self):
        """Test that consumer initializes correctly"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        self.assertIsNotNone(self.consumer)
        # Note: We can't test Kafka connections in unit tests
        
    def test_validate_transaction_v1(self):
        """Test validation of v1 transactions"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        # Valid v1 transaction
        valid_transaction = {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v1",
            "payload": {
                "transaction_id": str(uuid.uuid4()),
                "user_id": "user_12345",
                "timestamp": datetime.now().isoformat() + "Z",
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
                "producer_id": "generator-v1",
                "trace_id": str(uuid.uuid4())
            }
        }
        
        result = self.consumer.validate_transaction(valid_transaction)
        self.assertTrue(result)
        
    def test_validate_transaction_v2(self):
        """Test validation of v2 transactions"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        # Valid v2 transaction
        valid_transaction = {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v2",
            "payload": {
                "transaction_id": str(uuid.uuid4()),
                "user_id": "user_12345",
                "timestamp": datetime.now().isoformat() + "Z",
                "currency_from": "USD",
                "currency_to": "EUR",
                "exchange_rate": 0.85,
                "amount_original": 100.0,
                "amount_converted": 85.0,
                "payment_method": "apple_pay",
                "status": "refunded",
                "country": "US",
                "risk_score": 25.5,
                "device_type": "mobile"
            },
            "metadata": {
                "producer_id": "generator-v2",
                "trace_id": str(uuid.uuid4()),
                "ip_address": "192.168.1.1"
            }
        }
        
        result = self.consumer.validate_transaction(valid_transaction)
        self.assertTrue(result)
        
    def test_invalid_transaction_schema_version(self):
        """Test validation of transaction with invalid schema version"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        # Invalid schema version
        invalid_transaction = {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v3",  # Invalid version
            "payload": {
                "transaction_id": str(uuid.uuid4()),
                "user_id": "user_12345",
                "timestamp": datetime.now().isoformat() + "Z",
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
                "producer_id": "generator-v1",
                "trace_id": str(uuid.uuid4())
            }
        }
        
        result = self.consumer.validate_transaction(invalid_transaction)
        self.assertFalse(result)
        
    def test_invalid_transaction_missing_fields(self):
        """Test validation of transaction with missing required fields"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        # Missing required fields
        invalid_transaction = {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v1",
            "payload": {
                "transaction_id": str(uuid.uuid4()),
                # Missing user_id
                "timestamp": datetime.now().isoformat() + "Z",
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
                "producer_id": "generator-v1",
                "trace_id": str(uuid.uuid4())
            }
        }
        
        result = self.consumer.validate_transaction(invalid_transaction)
        self.assertFalse(result)
        
    def test_invalid_transaction_wrong_types(self):
        """Test validation of transaction with wrong data types"""
        if TransactionConsumer is None or self.consumer is None:
            self.skipTest("TransactionConsumer not available")
            
        # Wrong data types
        invalid_transaction = {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v1",
            "payload": {
                "transaction_id": str(uuid.uuid4()),
                "user_id": "user_12345",
                "timestamp": datetime.now().isoformat() + "Z",
                "currency_from": "USD",
                "currency_to": "EUR",
                "exchange_rate": -0.85,  # Negative exchange rate
                "amount_original": 100.0,
                "amount_converted": 85.0,
                "payment_method": "credit_card",
                "status": "success",
                "country": "US"
            },
            "metadata": {
                "producer_id": "generator-v1",
                "trace_id": str(uuid.uuid4())
            }
        }
        
        result = self.consumer.validate_transaction(invalid_transaction)
        self.assertFalse(result)

if __name__ == '__main__':
    unittest.main()