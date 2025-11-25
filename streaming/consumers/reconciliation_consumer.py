#!/usr/bin/env python3
"""
Reconciliation Consumer for Verifying Data Consistency Between Streaming and Batch Layers
"""

import json
import logging
import yaml
import time
from typing import Dict, Any
try:
    from kafka import KafkaConsumer
except ImportError:
    KafkaConsumer = None

try:
    import psycopg2
    from psycopg2.extras import Json
except ImportError:
    psycopg2 = None
    Json = None

# Load configuration
with open('config/settings.yaml', 'r') as f:
    config = yaml.safe_load(f)

# Configuration - Now using centralized config
KAFKA_BOOTSTRAP_SERVERS = config['kafka']['bootstrap_servers']
TRANSACTIONS_TOPIC = config['kafka']['topics']['transactions']
RECONCILIATION_CONSUMER_GROUP = config['kafka']['consumer_groups']['reconciliation']

# Database configuration - Now using centralized config
DB_CONFIG = {
    'host': config['database']['host'],
    'port': config['database']['port'],
    'user': config['database']['user'],
    'password': config['database']['password'],
    'database': config['database']['database']
}

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class ReconciliationConsumer:
    def __init__(self):
        # Initialize Kafka consumer
        if KafkaConsumer is None:
            raise ImportError("kafka-python is not installed")
        self.consumer = KafkaConsumer(
            TRANSACTIONS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=RECONCILIATION_CONSUMER_GROUP,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Initialize database connection
        self.db_conn = None
        if psycopg2 is not None:
            self._connect_db()
        
    def _connect_db(self):
        """Establish database connection"""
        try:
            if psycopg2 is None:
                raise ImportError("psycopg2 is not installed")
            self.db_conn = psycopg2.connect(**DB_CONFIG)
            self.db_conn.autocommit = False
            logger.info("Connected to PostgreSQL database")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise
            
    def check_consistency(self, transaction: Dict[str, Any]) -> bool:
        """Check if transaction exists in both streaming and batch layers"""
        if self.db_conn is None:
            logger.warning("Database not available, skipping consistency check")
            return True
            
        try:
            transaction_id = transaction['payload']['transaction_id']
            
            with self.db_conn.cursor() as cur:
                # Check if transaction exists in raw_events
                cur.execute("""
                    SELECT COUNT(*) FROM raw_events 
                    WHERE payload->>'transaction_id' = %s
                """, (transaction_id,))
                raw_count = cur.fetchone()[0]
                
                # Check if transaction exists in curated_transactions
                cur.execute("""
                    SELECT COUNT(*) FROM curated_transactions 
                    WHERE transaction_id = %s
                """, (transaction_id,))
                curated_count = cur.fetchone()[0]
                
                # Log reconciliation result
                if raw_count > 0 and curated_count > 0:
                    logger.debug(f"Transaction {transaction_id} consistent: found in both layers")
                    return True
                elif raw_count > 0 and curated_count == 0:
                    logger.warning(f"Transaction {transaction_id} inconsistency: in raw but not curated")
                    return False
                elif raw_count == 0 and curated_count > 0:
                    logger.warning(f"Transaction {transaction_id} inconsistency: in curated but not raw")
                    return False
                else:
                    logger.warning(f"Transaction {transaction_id} inconsistency: not found in either layer")
                    return False
                    
        except Exception as e:
            logger.error(f"Error during reconciliation check: {e}")
            return False
            
    def record_discrepancy(self, transaction: Dict[str, Any], discrepancy_type: str):
        """Record data discrepancy for further investigation"""
        if self.db_conn is None:
            logger.warning("Database not available, skipping discrepancy recording")
            return
            
        try:
            with self.db_conn.cursor() as cur:
                query = """
                INSERT INTO reconciliation_discrepancies (
                    transaction_id,
                    discrepancy_type,
                    transaction_data,
                    timestamp
                ) VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
                """
                cur.execute(query, (
                    transaction['payload']['transaction_id'],
                    discrepancy_type,
                    Json(transaction) if Json is not None else json.dumps(transaction)
                ))
                self.db_conn.commit()
                logger.info(f"Discrepancy recorded for transaction {transaction['payload']['transaction_id']}")
        except Exception as e:
            if self.db_conn is not None:
                self.db_conn.rollback()
            logger.error(f"Failed to record discrepancy: {e}")
            
    def process_transaction(self, msg):
        """Process a transaction for reconciliation"""
        try:
            transaction = msg.value
            logger.debug(f"Processing transaction {transaction['payload']['transaction_id']} for reconciliation")
            
            # Perform consistency check
            is_consistent = self.check_consistency(transaction)
            
            # Record discrepancies
            if not is_consistent:
                self.record_discrepancy(transaction, "inconsistency_detected")
                
        except Exception as e:
            logger.error(f"Error processing transaction for reconciliation: {e}")
            
    def run(self):
        """Main reconciliation consumer loop"""
        logger.info(f"Starting reconciliation consumer for topic: {TRANSACTIONS_TOPIC}")
        logger.info(f"Consumer group: {RECONCILIATION_CONSUMER_GROUP}")
        
        try:
            while True:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    continue
                    
                for topic_partition, messages in message_batch.items():
                    for msg in messages:
                        self.process_transaction(msg)
                        
        except KeyboardInterrupt:
            logger.info("Shutting down reconciliation consumer")
        except Exception as e:
            logger.error(f"Reconciliation consumer error: {e}")
        finally:
            self.consumer.close()
            if self.db_conn:
                self.db_conn.close()

if __name__ == "__main__":
    consumer = ReconciliationConsumer()
    consumer.run()