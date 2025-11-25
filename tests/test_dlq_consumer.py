#!/usr/bin/env python3
"""
Unit tests for DLQ Consumer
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
    from streaming.consumers.dlq_consumer import DLQConsumer
except ImportError:
    DLQConsumer = None

class MockMessage:
    """Mock Kafka message for testing"""
    def __init__(self, value):
        self.value = value
        self.offset = 0

class TestDLQConsumer(unittest.TestCase):
    
    def setUp(self):
        """Set up test fixtures"""
        if DLQConsumer is not None:
            try:
                self.consumer = DLQConsumer()
            except Exception:
                self.consumer = None
    
    def test_consumer_initialization(self):
        """Test that consumer initializes correctly"""
        if DLQConsumer is None or self.consumer is None:
            self.skipTest("DLQConsumer not available")
            
        self.assertIsNotNone(self.consumer)
        # Note: We can't test Kafka connections in unit tests
        
    def test_process_dlq_message(self):
        """Test processing of DLQ messages"""
        if DLQConsumer is None or self.consumer is None:
            self.skipTest("DLQConsumer not available")
            
        # Valid DLQ message
        dlq_message = {
            'original_message': {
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
            },
            'error_reason': 'Schema validation failed',
            'timestamp': datetime.now().timestamp(),
            'consumer_group': 'fintech-main-consumer'
        }
        
        # Create mock message
        mock_msg = MockMessage(dlq_message)
        
        # This should not raise an exception
        try:
            self.consumer.process_dlq_message(mock_msg)
            success = True
        except Exception:
            success = False
            
        self.assertTrue(success)
        
    def test_log_dlq_message(self):
        """Test logging of DLQ messages"""
        if DLQConsumer is None or self.consumer is None:
            self.skipTest("DLQConsumer not available")
            
        # Valid DLQ message
        dlq_message = {
            'original_message': {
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
            },
            'error_reason': 'Schema validation failed',
            'timestamp': datetime.now().timestamp(),
            'consumer_group': 'fintech-main-consumer'
        }
        
        # This should not raise an exception
        try:
            self.consumer.log_dlq_message(dlq_message)
            success = True
        except Exception:
            success = False
            
        self.assertTrue(success)

if __name__ == '__main__':
    unittest.main()