#!/usr/bin/env python3
"""
Test script to verify configuration consistency across the Fintech ETL system
"""

import sys
import os

# Add the project root to the Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from shared.config_utils import load_config, get_database_config

def test_config_consistency():
    """Test that all components use consistent configuration"""
    print("Testing configuration consistency...")
    
    # Load the main configuration
    config = load_config()
    
    # Extract database configuration
    db_config = get_database_config(config)
    
    # Verify database configuration
    assert db_config['host'] == 'postgres', f"Expected host 'postgres', got {db_config['host']}"
    assert db_config['port'] == 5433, f"Expected port 5433, got {db_config['port']}"
    assert db_config['user'] == 'demo', f"Expected user 'demo', got {db_config['user']}"
    assert db_config['database'] == 'warehouse', f"Expected database 'warehouse', got {db_config['database']}"
    
    print("✓ Database configuration is consistent")
    
    # Verify Kafka configuration
    kafka_config = config['kafka']
    assert 'localhost:9092' in kafka_config['bootstrap_servers'], "Expected localhost:9092 in bootstrap servers"
    
    print("✓ Kafka configuration is consistent")
    
    print("All configuration consistency tests passed!")

if __name__ == "__main__":
    test_config_consistency()