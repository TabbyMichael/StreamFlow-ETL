#!/usr/bin/env python3
"""
Integration tests for the Fintech ETL system
"""

import unittest
import sys
import os
from unittest.mock import patch, MagicMock, mock_open
import pandas as pd
from datetime import datetime
import json

# Add parent directory to path to import modules
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

class TestETLIntegration(unittest.TestCase):
    """Integration tests for the complete ETL pipeline"""
    
    @patch('streaming.consumers.transaction_consumer.psycopg2.connect')
    @patch('shared.kafka_utils.KafkaConsumer')
    @patch('shared.kafka_utils.KafkaProducer')
    @patch('streaming.consumers.transaction_consumer.prometheus_client.start_http_server')
    def test_transaction_consumer_integration(self, mock_start_server, mock_kafka_producer, mock_kafka_consumer, mock_psycopg2):
        """Test the complete transaction consumer flow"""
        # Mock Prometheus server to avoid port conflicts
        mock_start_server.return_value = None
        
        # Mock database connection
        mock_conn = MagicMock()
        mock_psycopg2.return_value = mock_conn
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        # Mock Kafka consumer
        mock_consumer = MagicMock()
        mock_kafka_consumer.return_value = mock_consumer
        
        # Mock Kafka producer
        mock_producer = MagicMock()
        mock_kafka_producer.return_value = mock_producer
        
        # Mock schema files
        with patch('builtins.open', mock_open(read_data='{"type": "object"}')):
            # Import the consumer
            from streaming.consumers.transaction_consumer import TransactionConsumer
            
            # Create consumer instance
            consumer = TransactionConsumer()
            
            # Verify mocks were called
            mock_kafka_consumer.assert_called()
            mock_kafka_producer.assert_called()
            mock_psycopg2.assert_called()
            
            # Test successful transaction processing
            mock_msg = MagicMock()
            mock_msg.value = {
                "event_id": "test-event-123",
                "source": "payment-service",
                "type": "payment.created",
                "schema_version": "v1",
                "payload": {
                    "transaction_id": "txn-456",
                    "user_id": "user-789",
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
                    "trace_id": "trace-123"
                }
            }
            
            # Mock the database cursor context manager
            mock_cursor.__enter__.return_value = mock_cursor
            mock_cursor.__exit__.return_value = None
            
            # Test process_message
            result = consumer.process_message(mock_msg)
            
            # Verify the result
            self.assertIsInstance(result, bool)
    
    @patch('batch.utils.extract.psycopg2.connect')
    def test_batch_extraction_integration(self, mock_psycopg2):
        """Test batch extraction flow"""
        # Mock database connection
        mock_conn = MagicMock()
        mock_psycopg2.return_value = mock_conn
        
        # Mock pandas read_sql_query
        with patch('batch.utils.extract.pd.read_sql_query') as mock_read_sql:
            mock_df = pd.DataFrame({
                'id': [1, 2],
                'transaction_id': ['txn-001', 'txn-002'],
                'amount_converted': [100.0, 200.0]
            })
            mock_read_sql.return_value = mock_df
            
            # Import and test extraction
            from batch.utils.extract import extract_curated_transactions
            
            result = extract_curated_transactions()
            
            # Verify the result
            self.assertIsInstance(result, pd.DataFrame)
            self.assertEqual(len(result), 2)
    
    @patch('batch.utils.load.psycopg2.connect')
    def test_batch_loading_integration(self, mock_psycopg2):
        """Test batch loading flow"""
        # Mock database connection
        mock_conn = MagicMock()
        mock_psycopg2.return_value = mock_conn
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        # Mock the database cursor context manager
        mock_cursor.__enter__.return_value = mock_cursor
        mock_cursor.__exit__.return_value = None
        
        # Create test data
        test_df = pd.DataFrame({
            'transaction_id': ['txn-001', 'txn-002'],
            'user_id': ['user-123', 'user-456'],
            'amount_converted': [100.0, 200.0],
            'status': ['success', 'success']
        })
        
        # Import and test loading
        from batch.utils.load import load_curated_transactions
        
        result = load_curated_transactions(test_df)
        
        # Verify the result
        self.assertIsInstance(result, dict)
        self.assertIn('success', result)
        self.assertIn('rows_inserted', result)
        self.assertIn('rows_updated', result)
    
    def test_data_transformation_pipeline(self):
        """Test the complete data transformation pipeline"""
        # Create test raw data
        raw_data = pd.DataFrame({
            'event_id': ['evt-001', 'evt-002'],
            'source': ['service-a', 'service-b'],
            'event_type': ['payment.created', 'payment.created'],
            'schema_version': ['v1', 'v1'],
            'payload': [
                '{"transaction_id": "txn-001", "user_id": "user-123", "amount_converted": 100.0, "status": "success"}',
                '{"transaction_id": "txn-002", "user_id": "user-456", "amount_converted": 200.0, "status": "success"}'
            ],
            'metadata': [
                '{"producer_id": "test", "trace_id": "trace-001"}',
                '{"producer_id": "test", "trace_id": "trace-002"}'
            ],
            'received_at': [datetime.now(), datetime.now()]
        })
        
        # Import and test transformation
        from batch.utils.transform import transform_raw_to_curated
        
        result = transform_raw_to_curated(raw_data)
        
        # Verify the result
        self.assertIsInstance(result, pd.DataFrame)

class TestEndToEndPipeline(unittest.TestCase):
    """End-to-end tests for the complete pipeline"""
    
    @patch('streaming.consumers.transaction_consumer.psycopg2.connect')
    @patch('shared.kafka_utils.KafkaConsumer')
    @patch('shared.kafka_utils.KafkaProducer')
    @patch('streaming.consumers.transaction_consumer.prometheus_client.start_http_server')
    @patch('batch.utils.extract.psycopg2.connect')
    @patch('batch.utils.load.psycopg2.connect')
    def test_complete_etl_flow(self, mock_load_connect, mock_extract_connect, mock_start_server, mock_kafka_producer, mock_kafka_consumer, mock_consumer_connect):
        """Test the complete ETL flow from streaming to batch processing"""
        # Mock Prometheus server to avoid port conflicts
        mock_start_server.return_value = None
        
        # Mock all database connections
        mock_conn = MagicMock()
        mock_consumer_connect.return_value = mock_conn
        mock_extract_connect.return_value = mock_conn
        mock_load_connect.return_value = mock_conn
        
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.__enter__.return_value = mock_cursor
        mock_cursor.__exit__.return_value = None
        
        # Mock Kafka
        mock_consumer = MagicMock()
        mock_kafka_consumer.return_value = mock_consumer
        mock_producer = MagicMock()
        mock_kafka_producer.return_value = mock_producer
        
        # Mock schema files
        with patch('builtins.open', mock_open(read_data='{"type": "object"}')):
            # Mock pandas operations
            with patch('batch.utils.extract.pd.read_sql_query') as mock_read_sql:
                mock_df = pd.DataFrame({
                    'transaction_id': ['txn-001'],
                    'amount_converted': [100.0]
                })
                mock_read_sql.return_value = mock_df
                
                # Test that all components can be imported and instantiated
                from streaming.consumers.transaction_consumer import TransactionConsumer
                from batch.utils.extract import extract_curated_transactions
                from batch.utils.load import load_curated_transactions
                
                # Create instances
                consumer = TransactionConsumer()
                extracted_data = extract_curated_transactions()
                load_result = load_curated_transactions(extracted_data)
                
                # Verify all components work
                self.assertIsNotNone(consumer)
                self.assertIsInstance(extracted_data, pd.DataFrame)
                self.assertIsInstance(load_result, dict)
                self.assertTrue(load_result.get('success', False))

if __name__ == '__main__':
    unittest.main()