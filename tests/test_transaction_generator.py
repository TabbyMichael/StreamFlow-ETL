#!/usr/bin/env python3
"""
Unit tests for Transaction Generator
"""

import unittest
import json
import uuid
from datetime import datetime
import sys
import os

# Add parent directory to path to import generator module
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

try:
    from streaming.producers.transaction_generator import TransactionGenerator
except ImportError:
    TransactionGenerator = None

class TestTransactionGenerator(unittest.TestCase):
    
    def setUp(self):
        """Set up test fixtures"""
        if TransactionGenerator is not None:
            self.generator = TransactionGenerator()
    
    def test_generator_initialization(self):
        """Test that generator initializes correctly"""
        if TransactionGenerator is None:
            self.skipTest("TransactionGenerator not available")
            
        self.assertIsNotNone(self.generator)
        self.assertIsNotNone(self.generator.producer)
        
    def test_generate_transaction_v1(self):
        """Test generation of v1 transactions"""
        if TransactionGenerator is None:
            self.skipTest("TransactionGenerator not available")
            
        transaction = self.generator.generate_transaction_v1()
        
        # Check basic structure
        self.assertIn('event_id', transaction)
        self.assertIn('source', transaction)
        self.assertIn('type', transaction)
        self.assertIn('schema_version', transaction)
        self.assertIn('payload', transaction)
        self.assertIn('metadata', transaction)
        
        # Check schema version
        self.assertEqual(transaction['schema_version'], 'v1')
        
        # Check payload structure
        payload = transaction['payload']
        self.assertIn('transaction_id', payload)
        self.assertIn('user_id', payload)
        self.assertIn('timestamp', payload)
        self.assertIn('currency_from', payload)
        self.assertIn('currency_to', payload)
        self.assertIn('exchange_rate', payload)
        self.assertIn('amount_original', payload)
        self.assertIn('amount_converted', payload)
        self.assertIn('payment_method', payload)
        self.assertIn('status', payload)
        self.assertIn('country', payload)
        
        # Check data types and formats
        self.assertTrue(uuid.UUID(transaction['event_id']))
        self.assertTrue(uuid.UUID(payload['transaction_id']))
        self.assertIsInstance(payload['amount_original'], float)
        self.assertIsInstance(payload['amount_converted'], float)
        self.assertGreater(payload['amount_original'], 0)
        self.assertGreater(payload['amount_converted'], 0)
        
        # Check timestamp format
        timestamp = datetime.fromisoformat(payload['timestamp'].replace('Z', '+00:00'))
        self.assertIsInstance(timestamp, datetime)
        
        # Check currency format
        self.assertRegex(payload['currency_from'], r'^[A-Z]{3}$')
        self.assertRegex(payload['currency_to'], r'^[A-Z]{3}$')
        
        # Check country format
        self.assertRegex(payload['country'], r'^[A-Z]{2}$')
        
    def test_generate_transaction_v2(self):
        """Test generation of v2 transactions"""
        if TransactionGenerator is None:
            self.skipTest("TransactionGenerator not available")
            
        transaction = self.generator.generate_transaction_v2()
        
        # Check basic structure
        self.assertIn('event_id', transaction)
        self.assertIn('source', transaction)
        self.assertIn('type', transaction)
        self.assertIn('schema_version', transaction)
        self.assertIn('payload', transaction)
        self.assertIn('metadata', transaction)
        
        # Check schema version
        self.assertEqual(transaction['schema_version'], 'v2')
        
        # Check payload structure (should include v1 fields plus new ones)
        payload = transaction['payload']
        self.assertIn('transaction_id', payload)
        self.assertIn('user_id', payload)
        self.assertIn('timestamp', payload)
        self.assertIn('currency_from', payload)
        self.assertIn('currency_to', payload)
        self.assertIn('exchange_rate', payload)
        self.assertIn('amount_original', payload)
        self.assertIn('amount_converted', payload)
        self.assertIn('payment_method', payload)
        self.assertIn('status', payload)
        self.assertIn('country', payload)
        self.assertIn('risk_score', payload)
        self.assertIn('device_type', payload)
        
        # Check new v2 fields
        self.assertIsInstance(payload['risk_score'], float)
        self.assertGreaterEqual(payload['risk_score'], 0)
        self.assertLessEqual(payload['risk_score'], 100)
        self.assertIn(payload['device_type'], ['mobile', 'desktop', 'tablet'])
        
    def test_generate_batch(self):
        """Test batch generation"""
        if TransactionGenerator is None:
            self.skipTest("TransactionGenerator not available")
            
        batch_size = 5
        batch = self.generator.generate_batch(batch_size)
        
        self.assertEqual(len(batch), batch_size)
        
        # Check that all transactions have required fields
        for transaction in batch:
            self.assertIn('event_id', transaction)
            self.assertIn('schema_version', transaction)
            self.assertIn('payload', transaction)
            
    def test_valid_json_serialization(self):
        """Test that generated transactions are JSON serializable"""
        if TransactionGenerator is None:
            self.skipTest("TransactionGenerator not available")
            
        transaction = self.generator.generate_transaction_v1()
        
        # This should not raise an exception
        json_string = json.dumps(transaction)
        parsed = json.loads(json_string)
        
        self.assertEqual(transaction, parsed)

if __name__ == '__main__':
    unittest.main()