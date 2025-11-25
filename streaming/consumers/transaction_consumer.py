#!/usr/bin/env python3
"""
Main Transaction Consumer with Idempotency, Schema Validation, and DLQ Support
"""

import json
import time
import logging
import sys
import os

# Add the project root to the Python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from typing import Dict, Any, Optional
import psycopg2
from psycopg2.extras import Json
from kafka import KafkaConsumer, KafkaProducer
import jsonschema
from jsonschema import ValidationError, Draft7Validator
import prometheus_client
from prometheus_client import Counter, Histogram, Gauge

# Use shared utilities
from shared.config_utils import load_config, get_database_config, get_kafka_config
from shared.db_utils import create_db_connection
from shared.kafka_utils import create_kafka_consumer, create_kafka_producer
from shared.logging_utils import setup_logger

# Load configuration
config = load_config()

# Configuration - Now using centralized config
KAFKA_BOOTSTRAP_SERVERS = config['kafka']['bootstrap_servers']
TRANSACTIONS_TOPIC = config['kafka']['topics']['transactions']
DLQ_TOPIC = config['kafka']['topics']['dlq']
CONSUMER_GROUP = config['kafka']['consumer_groups']['main']
BATCH_SIZE = config['streaming']['consumer']['batch_size']
COMMIT_INTERVAL = config['streaming']['consumer']['commit_interval']
MAX_RETRY_ATTEMPTS = config['streaming']['consumer']['max_retry_attempts']

# Database configuration - Now using centralized config
DB_CONFIG = get_database_config(config)

# Kafka configuration
KAFKA_CONFIG = get_kafka_config(config)

# Set up logging using shared utility
logger = setup_logger(__name__)

# Prometheus metrics
MESSAGES_CONSUMED = Counter('fintech_messages_consumed_total', 'Total messages consumed', ['status'])
MESSAGE_PROCESSING_TIME = Histogram('fintech_message_processing_seconds', 'Time spent processing messages')
DLQ_MESSAGES = Counter('fintech_dlq_messages_total', 'Messages sent to dead letter queue')
CURRENT_OFFSET = Gauge('fintech_current_offset', 'Current consumer offset')

class TransactionConsumer:
    def __init__(self):
        # Initialize Kafka consumer using shared utility
        self.consumer = create_kafka_consumer(
            topics=[TRANSACTIONS_TOPIC],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            max_poll_records=BATCH_SIZE
        )
        
        # Initialize Kafka producer for DLQ using shared utility
        self.dlq_producer = create_kafka_producer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        
        # Initialize database connection using shared utility
        self.db_conn = create_db_connection(DB_CONFIG)
        
        # Load schemas
        with open('streaming/schemas/transaction_v1.json') as f:
            self.schema_v1 = json.load(f)
        with open('streaming/schemas/transaction_v2.json') as f:
            self.schema_v2 = json.load(f)
            
        self.schemas = {
            'v1': self.schema_v1,
            'v2': self.schema_v2
        }
        
        # Initialize Prometheus
        prometheus_client.start_http_server(8001)
        
    def validate_transaction(self, transaction: Dict[str, Any]) -> bool:
        """Validate transaction against schema"""
        try:
            schema_version = transaction.get('schema_version')
            if schema_version not in self.schemas:
                logger.warning(f"Unknown schema version: {schema_version}")
                return False
                
            schema = self.schemas[schema_version]
            jsonschema.validate(instance=transaction, schema=schema)
            return True
        except jsonschema.ValidationError as e:
            logger.warning(f"Schema validation failed: {e.message}")
            return False
        except Exception as e:
            logger.error(f"Validation error: {e}")
            return False
            
    def upsert_raw_event(self, cur, msg) -> bool:
        """Upsert raw event to database with idempotency"""
        try:
            payload = msg.value
            event_id = payload.get("event_id")
            source = payload.get("source")
            event_type = payload.get("type")
            schema_version = payload.get("schema_version")
            p = payload.get("payload")
            meta = payload.get("metadata", {})
            
            query = """
            INSERT INTO raw_events (event_id, source, event_type, schema_version, payload, metadata)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id, source) DO UPDATE
              SET payload = EXCLUDED.payload, 
                  metadata = EXCLUDED.metadata, 
                  event_type = EXCLUDED.event_type, 
                  schema_version = EXCLUDED.schema_version,
                  received_at = CURRENT_TIMESTAMP
            RETURNING id;
            """
            cur.execute(query, (event_id, source, event_type, schema_version, Json(p), Json(meta)))
            return True
        except Exception as e:
            logger.error(f"Database upsert failed: {e}")
            return False
            
    def send_to_dlq(self, msg, error_reason: str):
        """Send message to dead letter queue"""
        try:
            dlq_message = {
                'original_message': msg.value,
                'error_reason': error_reason,
                'timestamp': time.time(),
                'consumer_group': CONSUMER_GROUP
            }
            self.dlq_producer.send(DLQ_TOPIC, dlq_message)
            self.dlq_producer.flush()
            DLQ_MESSAGES.inc()
            logger.warning(f"Message sent to DLQ: {error_reason}")
        except Exception as e:
            logger.error(f"Failed to send message to DLQ: {e}")
            
    def process_message(self, msg) -> bool:
        """Process a single message"""
        start_time = time.time()
        
        try:
            # Validate schema
            if not self.validate_transaction(msg.value):
                self.send_to_dlq(msg, "Schema validation failed")
                MESSAGES_CONSUMED.labels(status='invalid').inc()
                return False
                
            # Upsert to database
            if self.db_conn is not None:
                with self.db_conn.cursor() as cur:
                    if not self.upsert_raw_event(cur, msg):
                        self.send_to_dlq(msg, "Database upsert failed")
                        MESSAGES_CONSUMED.labels(status='db_error').inc()
                        return False
                        
                self.db_conn.commit()
            processing_time = time.time() - start_time
            MESSAGE_PROCESSING_TIME.observe(processing_time)
            MESSAGES_CONSUMED.labels(status='success').inc()
            return True
            
        except Exception as e:
            if self.db_conn is not None:
                self.db_conn.rollback()
            logger.error(f"Error processing message: {e}")
            self.send_to_dlq(msg, f"Processing error: {str(e)}")
            MESSAGES_CONSUMED.labels(status='processing_error').inc()
            return False
            
    def run(self):
        """Main consumer loop"""
        logger.info(f"Starting transaction consumer for topic: {TRANSACTIONS_TOPIC}")
        logger.info(f"Consumer group: {CONSUMER_GROUP}")
        logger.info(f"DLQ topic: {DLQ_TOPIC}")
        
        last_commit_time = time.time()
        
        try:
            while True:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    continue
                    
                for topic_partition, messages in message_batch.items():
                    for msg in messages:
                        CURRENT_OFFSET.set(msg.offset)
                        self.process_message(msg)
                        
                    # Commit offsets periodically
                    current_time = time.time()
                    if current_time - last_commit_time >= COMMIT_INTERVAL:
                        self.consumer.commit()
                        last_commit_time = current_time
                        logger.debug("Offsets committed")
                        
        except KeyboardInterrupt:
            logger.info("Shutting down consumer")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
            self.dlq_producer.close()
            if self.db_conn:
                self.db_conn.close()

if __name__ == "__main__":
    consumer = TransactionConsumer()
    consumer.run()