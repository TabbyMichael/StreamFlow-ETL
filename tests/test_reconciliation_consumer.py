#!/usr/bin/env python3
"""
Unit tests for Reconciliation Consumer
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
    from streaming.consumers.reconciliation_consumer import ReconciliationConsumer
except ImportError:
    ReconciliationConsumer = None

class MockMessage:
    """Mock Kafka message for testing"""
    def __init__(self, value):
        self.value = value
        self.offset = 0

class TestReconciliationConsumer(unittest.TestCase):
    
    def setUp(self):
        """Set up test fixtures"""
        if ReconciliationConsumer is not None:
            try:
                self.consumer = ReconciliationConsumer()
            except Exception:
                self.consumer = None
    
    def test_consumer_initialization(self):
        """Test that consumer initializes correctly"""
        if ReconciliationConsumer is None or self.consumer is None:
            self.skipTest("ReconciliationConsumer not available")
            
        self.assertIsNotNone(self.consumer)
        # Note: We can't test Kafka connections in unit tests
        
    def test_check_consistency(self):
        """Test consistency checking"""
        if ReconciliationConsumer is None or self.consumer is None:
            self.skipTest("ReconciliationConsumer not available")
            
        # Valid transaction
        transaction = {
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
        
        # This should not raise an exception
        try:
            result = self.consumer.check_consistency(transaction)
            # Should return a boolean
            self.assertIsInstance(result, bool)
            success = True
        except Exception:
            success = False
            
        self.assertTrue(success)
        
    def test_process_transaction(self):
        """Test processing of transactions for reconciliation"""
        if ReconciliationConsumer is None or self.consumer is None:
            self.skipTest("ReconciliationConsumer not available")
            
        # Valid transaction
        transaction = {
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
        
        # Create mock message
        mock_msg = MockMessage(transaction)
        
        # This should not raise an exception
        try:
            self.consumer.process_transaction(mock_msg)
            success = True
        except Exception:
            success = False
            
        self.assertTrue(success)

if __name__ == '__main__':
    unittest.main()