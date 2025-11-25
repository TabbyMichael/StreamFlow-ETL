#!/usr/bin/env python3
"""
Dead Letter Queue Consumer for Failed Messages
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
DLQ_TOPIC = config['kafka']['topics']['dlq']
DLQ_CONSUMER_GROUP = config['kafka']['consumer_groups']['dlq']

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

class DLQConsumer:
    def __init__(self):
        # Initialize Kafka consumer
        if KafkaConsumer is None:
            raise ImportError("kafka-python is not installed")
        self.consumer = KafkaConsumer(
            DLQ_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=DLQ_CONSUMER_GROUP,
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
            
    def log_dlq_message(self, dlq_message: Dict[str, Any]):
        """Log DLQ message to database for analysis"""
        if self.db_conn is None:
            logger.warning("Database not available, skipping DLQ message logging")
            return
            
        try:
            with self.db_conn.cursor() as cur:
                query = """
                INSERT INTO dlq_messages (
                    original_message, 
                    error_reason, 
                    timestamp, 
                    consumer_group
                ) VALUES (%s, %s, TO_TIMESTAMP(%s), %s)
                """
                cur.execute(query, (
                    Json(dlq_message.get('original_message', {})) if Json is not None else json.dumps(dlq_message.get('original_message', {})),
                    dlq_message.get('error_reason', 'Unknown'),
                    dlq_message.get('timestamp', time.time()),
                    dlq_message.get('consumer_group', 'unknown')
                ))
                self.db_conn.commit()
                logger.info("DLQ message logged to database")
        except Exception as e:
            if self.db_conn is not None:
                self.db_conn.rollback()
            logger.error(f"Failed to log DLQ message: {e}")
            
    def process_dlq_message(self, msg):
        """Process a DLQ message"""
        try:
            dlq_message = msg.value
            logger.warning(f"Processing DLQ message: {dlq_message.get('error_reason', 'Unknown error')}")
            
            # Log to database for analysis
            self.log_dlq_message(dlq_message)
            
            # In a real system, you might want to:
            # 1. Attempt manual correction
            # 2. Send alerts for certain error types
            # 3. Requeue after fixing the issue
            # 4. Generate reports
            
        except Exception as e:
            logger.error(f"Error processing DLQ message: {e}")
            
    def run(self):
        """Main DLQ consumer loop"""
        logger.info(f"Starting DLQ consumer for topic: {DLQ_TOPIC}")
        logger.info(f"Consumer group: {DLQ_CONSUMER_GROUP}")
        
        try:
            while True:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    continue
                    
                for topic_partition, messages in message_batch.items():
                    for msg in messages:
                        self.process_dlq_message(msg)
                        
        except KeyboardInterrupt:
            logger.info("Shutting down DLQ consumer")
        except Exception as e:
            logger.error(f"DLQ consumer error: {e}")
        finally:
            self.consumer.close()
            if self.db_conn:
                self.db_conn.close()

if __name__ == "__main__":
    consumer = DLQConsumer()
    consumer.run()