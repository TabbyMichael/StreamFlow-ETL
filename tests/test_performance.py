#!/usr/bin/env python3
"""
Performance tests for the Fintech ETL system
"""

import unittest
import sys
import os
import time
import pandas as pd
from unittest.mock import patch, MagicMock

# Add parent directory to path to import modules
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

class TestPerformance(unittest.TestCase):
    """Performance tests for ETL components"""
    
    def setUp(self):
        """Set up test data"""
        self.large_dataset = pd.DataFrame({
            'transaction_id': [f'txn-{i}' for i in range(1000)],
            'user_id': [f'user-{i % 100}' for i in range(1000)],
            'amount_converted': [float(i * 1.5) for i in range(1000)],
            'status': ['success' if i % 10 != 0 else 'failed' for i in range(1000)],
            'timestamp': pd.date_range('2025-01-01', periods=1000, freq='1min')
        })
    
    def test_transform_performance(self):
        """Test performance of data transformation"""
        # Import the transform function
        from batch.utils.transform import transform_raw_to_curated
        
        # Create large raw data set
        raw_data = pd.DataFrame({
            'event_id': [f'evt-{i}' for i in range(10000)],
            'source': ['service-a'] * 10000,
            'payload': [f'{{"transaction_id": "txn-{i}", "user_id": "user-{i % 100}", "amount_converted": {i * 1.5}}}' for i in range(10000)],
            'received_at': pd.date_range('2025-01-01', periods=10000, freq='1s')
        })
        
        # Measure transformation time
        start_time = time.time()
        result = transform_raw_to_curated(raw_data)
        end_time = time.time()
        
        # Check performance (should complete in reasonable time)
        execution_time = end_time - start_time
        self.assertLess(execution_time, 5.0)  # Should complete in less than 5 seconds
        self.assertIsInstance(result, pd.DataFrame)
        
        print(f"Transformation of 10,000 records took {execution_time:.2f} seconds")
    
    def test_metrics_calculation_performance(self):
        """Test performance of metrics calculation"""
        from batch.utils.transform import aggregate_daily_metrics
        
        # Measure metrics calculation time
        start_time = time.time()
        result = aggregate_daily_metrics(self.large_dataset)
        end_time = time.time()
        
        # Check performance
        execution_time = end_time - start_time
        self.assertLess(execution_time, 2.0)  # Should complete in less than 2 seconds
        self.assertIsInstance(result, pd.DataFrame)
        
        print(f"Metrics calculation for 1,000 records took {execution_time:.2f} seconds")
    
    @patch('batch.utils.load.psycopg2.connect')
    def test_loading_performance(self, mock_psycopg2):
        """Test performance of data loading"""
        # Mock database connection
        mock_conn = MagicMock()
        mock_psycopg2.return_value = mock_conn
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.__enter__.return_value = mock_cursor
        mock_cursor.__exit__.return_value = None
        
        # Import the load function
        from batch.utils.load import load_curated_transactions
        
        # Measure loading time
        start_time = time.time()
        result = load_curated_transactions(self.large_dataset)
        end_time = time.time()
        
        # Check performance
        execution_time = end_time - start_time
        self.assertLess(execution_time, 3.0)  # Should complete in less than 3 seconds
        self.assertIsInstance(result, dict)
        self.assertTrue(result.get('success', False))
        
        print(f"Loading of 1,000 records took {execution_time:.2f} seconds")

class TestScalability(unittest.TestCase):
    """Scalability tests for ETL components"""
    
    @patch('batch.utils.load.psycopg2.connect')
    def test_loading_scalability(self, mock_psycopg2):
        """Test how loading performance scales with data size"""
        # Mock database connection
        mock_conn = MagicMock()
        mock_psycopg2.return_value = mock_conn
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.__enter__.return_value = mock_cursor
        mock_cursor.__exit__.return_value = None
        
        from batch.utils.load import load_curated_transactions
        
        # Test with different data sizes
        sizes = [100, 500, 1000, 2000]
        times = []
        
        for size in sizes:
            # Create test data
            test_data = pd.DataFrame({
                'transaction_id': [f'txn-{i}' for i in range(size)],
                'user_id': [f'user-{i % 100}' for i in range(size)],
                'amount_converted': [float(i * 1.5) for i in range(size)],
                'status': ['success'] * size
            })
            
            # Measure time
            start_time = time.time()
            result = load_curated_transactions(test_data)
            end_time = time.time()
            
            execution_time = end_time - start_time
            times.append(execution_time)
            
            print(f"Loading {size} records took {execution_time:.2f} seconds")
            
            # Verify success
            self.assertTrue(result.get('success', False))
        
        # Check that time increases reasonably (not exponentially)
        # For linear scaling, time for 2000 records should be roughly 20x time for 100 records
        # We'll be more lenient and allow up to 30x
        if len(times) >= 4:
            expected_ratio = 20  # 2000/100
            actual_ratio = times[3] / times[0] if times[0] > 0 else 0
            self.assertLess(actual_ratio, expected_ratio * 1.5)  # Allow 50% buffer

if __name__ == '__main__':
    unittest.main()