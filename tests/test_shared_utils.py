#!/usr/bin/env python3
"""
Unit tests for Shared Utilities
"""

import unittest
import sys
import os

# Add parent directory to path to import shared utility modules
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from shared.config_utils import load_config, get_database_config, get_kafka_config
from shared.logging_utils import setup_logger, setup_basic_logging

class TestConfigUtils(unittest.TestCase):
    
    def test_load_config(self):
        """Test loading configuration"""
        config = load_config()
        self.assertIsInstance(config, dict)
        
        # Check that we have the expected top-level keys
        expected_keys = ['kafka', 'database', 'streaming', 'batch', 'monitoring', 'data_quality']
        for key in expected_keys:
            self.assertIn(key, config)
    
    def test_get_database_config(self):
        """Test extracting database configuration"""
        config = load_config()
        db_config = get_database_config(config)
        
        self.assertIsInstance(db_config, dict)
        
        # Check that we have the expected database keys
        expected_keys = ['host', 'port', 'user', 'password', 'database']
        for key in expected_keys:
            self.assertIn(key, db_config)
    
    def test_get_kafka_config(self):
        """Test extracting Kafka configuration"""
        config = load_config()
        kafka_config = get_kafka_config(config)
        
        self.assertIsInstance(kafka_config, dict)
        
        # Check that we have the expected Kafka keys
        self.assertIn('bootstrap_servers', kafka_config)

class TestLoggingUtils(unittest.TestCase):
    
    def test_setup_logger(self):
        """Test setting up a logger"""
        logger = setup_logger('test_logger')
        self.assertIsNotNone(logger)
        
        # Test that we can log something
        logger.info("Test log message")
    
    def test_setup_basic_logging(self):
        """Test setting up basic logging"""
        # This should not raise an exception
        try:
            setup_basic_logging()
            success = True
        except Exception:
            success = False
            
        self.assertTrue(success)

class TestDBUtils(unittest.TestCase):
    
    def test_db_utils_import(self):
        """Test that db_utils can be imported"""
        try:
            from shared.db_utils import create_db_connection, execute_query, execute_query_with_result
            imported = True
        except ImportError:
            imported = False
            
        self.assertTrue(imported)
    
    def test_db_utils_functions_exist(self):
        """Test that db_utils functions exist and are callable"""
        try:
            from shared.db_utils import create_db_connection, execute_query, execute_query_with_result
            
            # Check that functions are callable
            self.assertTrue(callable(create_db_connection))
            self.assertTrue(callable(execute_query))
            self.assertTrue(callable(execute_query_with_result))
            
            imported = True
        except ImportError:
            imported = False
            
        self.assertTrue(imported)

class TestKafkaUtils(unittest.TestCase):
    
    def test_kafka_utils_import(self):
        """Test that kafka_utils can be imported"""
        try:
            from shared.kafka_utils import create_kafka_consumer, create_kafka_producer
            imported = True
        except ImportError:
            imported = False
            
        self.assertTrue(imported)
    
    def test_kafka_utils_functions_exist(self):
        """Test that kafka_utils functions exist and are callable"""
        try:
            from shared.kafka_utils import create_kafka_consumer, create_kafka_producer
            
            # Check that functions are callable
            self.assertTrue(callable(create_kafka_consumer))
            self.assertTrue(callable(create_kafka_producer))
            
            imported = True
        except ImportError:
            imported = False
            
        self.assertTrue(imported)

if __name__ == '__main__':
    unittest.main()