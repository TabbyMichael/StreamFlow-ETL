#!/usr/bin/env python3
"""
Shared Kafka utilities for the Fintech ETL system
"""

import json
from typing import Dict, Any, List, Optional
from kafka import KafkaConsumer, KafkaProducer

def create_kafka_consumer(
    topics: List[str],
    bootstrap_servers: List[str],
    group_id: str,
    auto_offset_reset: str = 'earliest',
    enable_auto_commit: bool = False,
    max_poll_records: int = 100
) -> KafkaConsumer:
    """
    Create a Kafka consumer with the provided configuration
    
    Args:
        topics (List[str]): List of topics to subscribe to
        bootstrap_servers (List[str]): Kafka bootstrap servers
        group_id (str): Consumer group ID
        auto_offset_reset (str): Auto offset reset policy
        enable_auto_commit (bool): Whether to enable auto commit
        max_poll_records (int): Maximum number of records to poll
        
    Returns:
        KafkaConsumer: Configured Kafka consumer
    """
    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=enable_auto_commit,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        max_poll_records=max_poll_records
    )
    return consumer

def create_kafka_producer(bootstrap_servers: List[str]) -> KafkaProducer:
    """
    Create a Kafka producer with the provided configuration
    
    Args:
        bootstrap_servers (List[str]): Kafka bootstrap servers
        
    Returns:
        KafkaProducer: Configured Kafka producer
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    return producer