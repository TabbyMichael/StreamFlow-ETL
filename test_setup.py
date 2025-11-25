#!/usr/bin/env python3
"""
Test script to verify Fintech ETL Pipeline setup
"""

import sys
import subprocess
import time
import os
import psycopg2
from kafka import KafkaConsumer, KafkaProducer
import yaml

def check_python_packages():
    """Check if required Python packages are installed"""
    print("🔍 Checking Python packages...")
    
    # Check if we're in a virtual environment
    in_venv = hasattr(sys, 'real_prefix') or (hasattr(sys, 'base_prefix') and sys.base_prefix != sys.prefix)
    if not in_venv:
        print("⚠️  Not running in a virtual environment. Some packages may be missing.")
    
    required_packages = [
        'kafka-python',
        'psycopg2',
        'PyYAML',
        'pandas',
        'numpy',
        'prefect',
        'great_expectations',
        'jsonschema',
        'prometheus_client',
        'streamlit',
        'plotly'
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            __import__(package.replace('-', '_'))
            print(f"✅ {package}")
        except ImportError:
            missing_packages.append(package)
            print(f"❌ {package}")
    
    if missing_packages:
        print(f"\n⚠️  Missing packages: {', '.join(missing_packages)}")
        if in_venv:
            print("💡 Install with: pip install -r requirements.txt")
        else:
            print("💡 Activate virtual environment and install with: pip install -r requirements.txt")
            print("   Or install system-wide with: pip install --break-system-packages -r requirements.txt (not recommended)")
        return False
    
    print("✅ All Python packages are installed")
    return True

def check_docker_services():
    """Check if Docker services are running"""
    print("\n🔍 Checking Docker services...")
    
    try:
        # Check if docker is installed
        subprocess.run(['docker', '--version'], check=True, capture_output=True)
        
        # Check if docker-compose is installed
        subprocess.run(['docker-compose', '--version'], check=True, capture_output=True)
        
        # Check running services
        result = subprocess.run(['docker-compose', 'ps'], capture_output=True, text=True)
        print(result.stdout)
        
        if "Exit" in result.stdout:
            print("⚠️  Some services are not running properly")
            return False
        else:
            print("✅ Docker services are running")
            return True
            
    except subprocess.CalledProcessError:
        print("❌ Docker or Docker Compose is not installed or not working properly")
        return False
    except FileNotFoundError:
        print("❌ Docker or Docker Compose is not installed")
        return False

def check_database_connection():
    """Check if database connection works"""
    print("\n🔍 Checking database connection...")
    
    try:
        # Load configuration
        with open('config/settings.yaml', 'r') as f:
            config = yaml.safe_load(f)
        
        # Database configuration
        db_config = {
            'host': config['database']['host'],
            'port': config['database']['port'],
            'user': config['database']['user'],
            'password': config['database']['password'],
            'database': config['database']['database']
        }
        
        # Try to connect
        conn = psycopg2.connect(**db_config)
        cur = conn.cursor()
        
        # Run a simple query
        cur.execute("SELECT version();")
        version = cur.fetchone()
        print(f"✅ Database connected: {version[0]}")
        
        # Check if tables exist
        cur.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        tables = cur.fetchall()
        print(f"📊 Database tables: {[table[0] for table in tables]}")
        
        conn.close()
        return True
        
    except Exception as e:
        print(f"❌ Database connection failed: {e}")
        return False

def check_kafka_connection():
    """Check if Kafka/Redpanda connection works"""
    print("\n🔍 Checking Kafka connection...")
    
    try:
        # Load configuration
        with open('config/settings.yaml', 'r') as f:
            config = yaml.safe_load(f)
        
        bootstrap_servers = config['kafka']['bootstrap_servers']
        
        # Try to create producer
        producer = KafkaProducer(bootstrap_servers=bootstrap_servers)
        print("✅ Kafka producer connected")
        
        # Try to create consumer
        consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers)
        print("✅ Kafka consumer connected")
        
        # List topics
        topics = consumer.topics()
        print(f"📋 Kafka topics: {topics}")
        
        producer.close()
        consumer.close()
        return True
        
    except Exception as e:
        print(f"❌ Kafka connection failed: {e}")
        return False

def main():
    """Main test function"""
    print("🧪 Fintech ETL Pipeline Setup Test")
    print("=" * 50)
    
    tests = [
        check_python_packages,
        check_docker_services,
        check_database_connection,
        check_kafka_connection
    ]
    
    results = []
    
    for test in tests:
        try:
            result = test()
            results.append(result)
        except Exception as e:
            print(f"❌ Test failed with exception: {e}")
            results.append(False)
        time.sleep(1)  # Small delay between tests
    
    print("\n" + "=" * 50)
    if all(results):
        print("🎉 All tests passed! Your Fintech ETL Pipeline is ready!")
        return 0
    else:
        print("⚠️  Some tests failed. Please check the output above.")
        return 1

if __name__ == "__main__":
    sys.exit(main())