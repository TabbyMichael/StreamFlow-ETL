#!/usr/bin/env python3
"""
Shared configuration utilities for the Fintech ETL system
"""

import yaml
import os
from typing import Dict, Any

def load_config(config_path: str = 'config/settings.yaml') -> Dict[str, Any]:
    """
    Load configuration from YAML file with fallback defaults
    
    Args:
        config_path (str): Path to the configuration file
        
    Returns:
        Dict[str, Any]: Configuration dictionary
    """
    try:
        # Try to load local configuration first (for local development)
        with open('config/local_settings.yaml', 'r') as f:
            config = yaml.safe_load(f)
    except FileNotFoundError:
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
        except FileNotFoundError:
            # Use the same defaults as in settings.yaml
            config = {
                'kafka': {
                    'bootstrap_servers': ['localhost:9092'],
                    'topics': {
                        'transactions': 'fintech-transactions',
                        'dlq': 'fintech-dlq',
                        'enriched': 'fintech-enriched'
                    },
                    'consumer_groups': {
                        'main': 'fintech-main-consumer',
                        'dlq': 'fintech-dlq-consumer',
                        'reconciliation': 'fintech-reconciliation-consumer'
                    }
                },
                'database': {
                    'host': 'postgres',
                    'port': 5433,
                    'user': 'demo',
                    'password': 'demo',
                    'database': 'warehouse',
                    'connection_pool_size': 10
                },
                'streaming': {
                    'generator': {
                        'transactions_per_second': 30,
                        'batch_size': 10
                    },
                    'consumer': {
                        'batch_size': 100,
                        'commit_interval': 5.0,
                        'max_retry_attempts': 3
                    }
                },
                'batch': {
                    'prefect': {
                        'api_url': 'http://prefect-server:4200/api'
                    },
                    'schedules': {
                        'daily_aggregation': '0 1 * * *',
                        'hourly_reconciliation': '0 * * * *',
                        'late_data_processing': '30 2 * * *'
                    }
                },
                'monitoring': {
                    'prometheus': {
                        'pushgateway_url': 'http://prometheus:9091'
                    },
                    'metrics_prefix': 'fintech_pipeline'
                },
                'data_quality': {
                    'validation_enabled': True,
                    'anomaly_detection_threshold': 2.5
                }
            }
    return config

def get_database_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract database configuration from the main configuration
    
    Args:
        config (Dict[str, Any]): Main configuration dictionary
        
    Returns:
        Dict[str, Any]: Database configuration
    """
    return {
        'host': config['database']['host'],
        'port': config['database']['port'],
        'user': config['database']['user'],
        'password': config['database']['password'],
        'database': config['database']['database']
    }

def get_kafka_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract Kafka configuration from the main configuration
    
    Args:
        config (Dict[str, Any]): Main configuration dictionary
        
    Returns:
        Dict[str, Any]: Kafka configuration
    """
    return {
        'bootstrap_servers': config['kafka']['bootstrap_servers']
    }