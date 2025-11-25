#!/usr/bin/env python3
"""
Synthetic Fintech Transaction Generator
Produces 20-50 events/second to Redpanda topic
"""

import json
import uuid
import random
import time
import asyncio
from datetime import datetime, timezone
from typing import Dict, Any
import yaml
from kafka import KafkaProducer

# Load configuration
try:
    # Try to load local configuration first (for local development)
    with open('config/local_settings.yaml', 'r') as f:
        config = yaml.safe_load(f)
except FileNotFoundError:
    # Fall back to default configuration
    with open('config/settings.yaml', 'r') as f:
        config = yaml.safe_load(f)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = config['kafka']['bootstrap_servers']
TRANSACTIONS_TOPIC = config['kafka']['topics']['transactions']
TRANSACTIONS_PER_SECOND = config['streaming']['generator']['transactions_per_second']
BATCH_SIZE = config['streaming']['generator']['batch_size']

# Sample data pools
CURRENCIES = ['USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF', 'CNY', 'SEK', 'NZD']
COUNTRIES = ['US', 'GB', 'DE', 'FR', 'JP', 'CA', 'AU', 'CH', 'CN', 'SE', 'NZ', 'SG', 'BR', 'IN', 'MX']
PAYMENT_METHODS_V1 = ['credit_card', 'debit_card', 'paypal', 'bank_transfer', 'crypto']
PAYMENT_METHODS_V2 = PAYMENT_METHODS_V1 + ['apple_pay', 'google_pay']
STATUSES = ['success', 'failed', 'pending']
DEVICE_TYPES = ['mobile', 'desktop', 'tablet']

class TransactionGenerator:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.counter = 0
        
    def generate_transaction_v1(self) -> Dict[str, Any]:
        """Generate a v1 transaction"""
        transaction_id = str(uuid.uuid4())
        user_id = f"user_{random.randint(1000, 99999)}"
        
        currency_from = random.choice(CURRENCIES)
        currency_to = random.choice([c for c in CURRENCIES if c != currency_from])
        
        exchange_rate = round(random.uniform(0.5, 2.5), 6)
        amount_original = round(random.uniform(10.0, 10000.0), 2)
        amount_converted = round(amount_original * exchange_rate, 2)
        
        return {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v1",
            "payload": {
                "transaction_id": transaction_id,
                "user_id": user_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "currency_from": currency_from,
                "currency_to": currency_to,
                "exchange_rate": exchange_rate,
                "amount_original": amount_original,
                "amount_converted": amount_converted,
                "payment_method": random.choice(PAYMENT_METHODS_V1),
                "status": random.choice(STATUSES),
                "country": random.choice(COUNTRIES)
            },
            "metadata": {
                "producer_id": "generator-v1",
                "trace_id": str(uuid.uuid4())
            }
        }
    
    def generate_transaction_v2(self) -> Dict[str, Any]:
        """Generate a v2 transaction with additional fields"""
        transaction_id = str(uuid.uuid4())
        user_id = f"user_{random.randint(1000, 99999)}"
        
        currency_from = random.choice(CURRENCIES)
        currency_to = random.choice([c for c in CURRENCIES if c != currency_from])
        
        exchange_rate = round(random.uniform(0.5, 2.5), 6)
        amount_original = round(random.uniform(10.0, 10000.0), 2)
        amount_converted = round(amount_original * exchange_rate, 2)
        
        return {
            "event_id": str(uuid.uuid4()),
            "source": "payment-service",
            "type": "payment.created",
            "schema_version": "v2",
            "payload": {
                "transaction_id": transaction_id,
                "user_id": user_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "currency_from": currency_from,
                "currency_to": currency_to,
                "exchange_rate": exchange_rate,
                "amount_original": amount_original,
                "amount_converted": amount_converted,
                "payment_method": random.choice(PAYMENT_METHODS_V2),
                "status": random.choice(STATUSES + ['refunded']),
                "country": random.choice(COUNTRIES),
                "risk_score": round(random.uniform(0, 100), 2),
                "device_type": random.choice(DEVICE_TYPES)
            },
            "metadata": {
                "producer_id": "generator-v2",
                "trace_id": str(uuid.uuid4()),
                "ip_address": f"{random.randint(1, 255)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(0, 255)}"
            }
        }
    
    def generate_batch(self, batch_size: int) -> list:
        """Generate a batch of transactions with mixed schema versions"""
        transactions = []
        for _ in range(batch_size):
            # 80% v1, 20% v2 to simulate schema evolution
            if random.random() < 0.8:
                transactions.append(self.generate_transaction_v1())
            else:
                transactions.append(self.generate_transaction_v2())
        return transactions
    
    async def send_batch(self, transactions: list):
        """Send a batch of transactions to Kafka"""
        for transaction in transactions:
            self.producer.send(TRANSACTIONS_TOPIC, transaction)
            self.counter += 1
        self.producer.flush()
        
    async def run(self):
        """Main generator loop"""
        print(f"Starting transaction generator: {TRANSACTIONS_PER_SECOND} transactions/second")
        print(f"Kafka broker: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Topic: {TRANSACTIONS_TOPIC}")
        
        start_time = time.time()
        transactions_sent = 0
        
        try:
            while True:
                batch = self.generate_batch(BATCH_SIZE)
                await self.send_batch(batch)
                transactions_sent += len(batch)
                
                # Calculate sleep time to maintain desired rate
                elapsed = time.time() - start_time
                expected_time = transactions_sent / TRANSACTIONS_PER_SECOND
                sleep_time = max(0, expected_time - elapsed)
                
                if sleep_time > 0:
                    await asyncio.sleep(sleep_time)
                    
                # Print stats every 1000 transactions
                if self.counter % 1000 == 0:
                    print(f"Sent {self.counter} transactions")
                    
        except KeyboardInterrupt:
            print(f"\nStopping generator. Total transactions sent: {self.counter}")
        finally:
            self.producer.close()

if __name__ == "__main__":
    generator = TransactionGenerator()
    asyncio.run(generator.run())