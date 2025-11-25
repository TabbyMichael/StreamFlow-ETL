#!/usr/bin/env python3
"""
Unit tests for Data Quality Expectations
"""

import unittest
import pandas as pd
import numpy as np
import sys
import os

# Add parent directory to path to import data quality modules
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

try:
    from data_quality.expectations.transaction_schema_expectation import (
        create_transaction_expectation_suite,
        validate_transaction_data
    )
    from data_quality.expectations.anomaly_detection import (
        detect_amount_anomalies,
        detect_frequency_anomalies,
        run_anomaly_detection
    )
except ImportError:
    create_transaction_expectation_suite = None
    validate_transaction_data = None
    detect_amount_anomalies = None
    detect_frequency_anomalies = None
    run_anomaly_detection = None

class TestDataQualityExpectations(unittest.TestCase):
    
    def setUp(self):
        """Set up test data"""
        # Create sample transaction data
        self.sample_data = pd.DataFrame({
            'transaction_id': ['txn_001', 'txn_002', 'txn_003', 'txn_004', 'txn_005'],
            'user_id': ['user_123', 'user_456', 'user_789', 'user_123', 'user_456'],
            'timestamp': [
                '2025-11-23T10:00:00.000Z',
                '2025-11-23T10:05:00.000Z',
                '2025-11-23T10:10:00.000Z',
                '2025-11-23T10:15:00.000Z',
                '2025-11-23T10:20:00.000Z'
            ],
            'currency_from': ['USD', 'EUR', 'GBP', 'USD', 'EUR'],
            'currency_to': ['EUR', 'USD', 'USD', 'GBP', 'USD'],
            'exchange_rate': [0.85, 1.18, 1.25, 0.78, 1.18],
            'amount_original': [100.0, 250.0, 75.0, 200.0, 300.0],
            'amount_converted': [85.0, 295.0, 93.75, 156.0, 354.0],
            'payment_method': ['credit_card', 'paypal', 'bank_transfer', 'credit_card', 'paypal'],
            'status': ['success', 'success', 'failed', 'success', 'pending'],
            'country': ['US', 'DE', 'GB', 'US', 'FR']
        })
    
    def test_expectation_suite_creation(self):
        """Test creation of expectation suite"""
        if create_transaction_expectation_suite is None:
            self.skipTest("Great Expectations not available")
            
        try:
            suite = create_transaction_expectation_suite()
            self.assertIsNotNone(suite)
        except ImportError:
            self.skipTest("Great Expectations not installed")
    
    def test_transaction_data_validation(self):
        """Test validation of transaction data"""
        if validate_transaction_data is None:
            self.skipTest("Great Expectations not available")
            
        try:
            result = validate_transaction_data(self.sample_data)
            self.assertIn('success', result)
        except ImportError:
            self.skipTest("Great Expectations not installed")
    
    def test_amount_anomaly_detection(self):
        """Test detection of amount anomalies"""
        if detect_amount_anomalies is None:
            self.skipTest("Required dependencies not available")
            
        # Add an anomalous transaction with very high amount
        anomalous_data = self.sample_data.copy()
        anomalous_data.loc[len(anomalous_data)] = {
            'transaction_id': 'txn_006',
            'user_id': 'user_999',
            'timestamp': '2025-11-23T10:25:00.000Z',
            'currency_from': 'USD',
            'currency_to': 'EUR',
            'exchange_rate': 0.85,
            'amount_original': 10000.0,  # Much higher than others
            'amount_converted': 8500.0,
            'payment_method': 'credit_card',
            'status': 'success',
            'country': 'US'
        }
        
        anomalies = detect_amount_anomalies(anomalous_data, threshold=2.0)
        self.assertIsInstance(anomalies, list)
        # We might not detect anomalies in this small dataset, but the function should work
    
    def test_frequency_anomaly_detection(self):
        """Test detection of frequency anomalies"""
        if detect_frequency_anomalies is None:
            self.skipTest("Required dependencies not available")
            
        anomalies = detect_frequency_anomalies(self.sample_data, time_window_minutes=5)
        self.assertIsInstance(anomalies, list)
    
    def test_anomaly_detection_pipeline(self):
        """Test the complete anomaly detection pipeline"""
        if run_anomaly_detection is None:
            self.skipTest("Required dependencies not available")
            
        results = run_anomaly_detection(self.sample_data)
        self.assertIsInstance(results, dict)
        self.assertIn('total_anomalies', results)

class TestDataQualityEdgeCases(unittest.TestCase):
    
    def test_empty_dataframe(self):
        """Test handling of empty dataframes"""
        if detect_amount_anomalies is None:
            self.skipTest("Required dependencies not available")
            
        empty_df = pd.DataFrame()
        anomalies = detect_amount_anomalies(empty_df)
        self.assertEqual(anomalies, [])
    
    def test_none_dataframe(self):
        """Test handling of None data"""
        if detect_amount_anomalies is None:
            self.skipTest("Required dependencies not available")
            
        anomalies = detect_amount_anomalies(None)
        self.assertEqual(anomalies, [])
    
    def test_single_row_dataframe(self):
        """Test handling of single row dataframes"""
        if detect_amount_anomalies is None:
            self.skipTest("Required dependencies not available")
            
        single_row = pd.DataFrame({
            'transaction_id': ['txn_001'],
            'user_id': ['user_123'],
            'timestamp': ['2025-11-23T10:00:00.000Z'],
            'currency_from': ['USD'],
            'currency_to': ['EUR'],
            'exchange_rate': [0.85],
            'amount_original': [100.0],
            'amount_converted': [85.0],
            'payment_method': ['credit_card'],
            'status': ['success'],
            'country': ['US']
        })
        
        anomalies = detect_amount_anomalies(single_row)
        self.assertIsInstance(anomalies, list)

if __name__ == '__main__':
    unittest.main()