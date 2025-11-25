#!/usr/bin/env python3
"""
Daily Aggregation Flow for Fintech Transactions
"""

try:
    import pandas as pd
except ImportError:
    pd = None

try:
    import psycopg2
except ImportError:
    psycopg2 = None

from datetime import datetime, timedelta
from typing import Dict, Any, Optional
import yaml

try:
    from prefect import flow, task, get_run_logger
except ImportError:
    # Mock prefect for standalone execution
    def flow(*args, **kwargs):
        def decorator(fn):
            return fn
        return decorator
    
    def task(*args, **kwargs):
        def decorator(fn):
            return fn
        return decorator
    
    def get_run_logger():
        import logging
        return logging.getLogger(__name__)

import json

# Load configuration
try:
    # Try to load local configuration first (for local development)
    with open('config/local_settings.yaml', 'r') as f:
        config = yaml.safe_load(f)
except FileNotFoundError:
    try:
        # Fall back to default configuration
        with open('config/settings.yaml', 'r') as f:
            config = yaml.safe_load(f)
    except FileNotFoundError:
        # Use the same defaults as in settings.yaml
        config = {
            'database': {
                'host': 'postgres',
                'port': 5433,
                'user': 'demo',
                'password': 'demo',
                'database': 'warehouse'
            }
        }

# Database configuration
DB_CONFIG = {
    'host': config['database']['host'],
    'port': config['database']['port'],
    'user': config['database']['user'],
    'password': config['database']['password'],
    'database': config['database']['database']
}

@task(retries=3, retry_delay_seconds=60)
def extract_daily_data(date: str) -> Any:
    """Extract daily transaction data from curated_transactions table"""
    logger = get_run_logger()
    logger.info(f"Extracting data for date: {date}")
    
    try:
        if psycopg2 is None or pd is None:
            raise ImportError("Required dependencies not installed")
        if psycopg2 is None or pd is None:
            raise ImportError("Required dependencies not installed")
        conn = psycopg2.connect(**DB_CONFIG)
        query = """
        SELECT *
        FROM curated_transactions
        WHERE DATE(timestamp) = %s
        """
        df = pd.read_sql_query(query, conn, params=[date])
        conn.close()
        
        logger.info(f"Extracted {len(df)} records for {date}")
        return df
    except Exception as e:
        logger.error(f"Failed to extract data: {e}")
        raise

@task
def calculate_metrics(df: Any) -> Dict[str, Any]:
    """Calculate daily metrics from transaction data"""
    logger = get_run_logger()
    logger.info("Calculating daily metrics")
    
    if df.empty:
        logger.warning("No data to process")
        return {}
    
    try:
        # Basic metrics
        total_transactions = len(df)
        total_amount = float(df['amount_converted'].sum())
        success_rate = float((df['status'] == 'success').mean())
        
        # Payment method distribution
        payment_methods = df['payment_method'].value_counts().to_dict()
        
        # Country distribution
        countries = df['country'].value_counts().to_dict()
        
        # Fraud detection
        fraud_cases = len(df[df['risk_score'] > 80])
        
        metrics = {
            'total_transactions': total_transactions,
            'total_amount': total_amount,
            'success_rate': success_rate,
            'payment_methods': payment_methods,
            'countries': countries,
            'fraud_cases': fraud_cases
        }
        
        logger.info(f"Calculated metrics: {metrics}")
        return metrics
    except Exception as e:
        logger.error(f"Failed to calculate metrics: {e}")
        raise

@task(retries=3, retry_delay_seconds=30)
def load_daily_metrics(date: str, metrics: Dict[str, Any]):
    """Load daily metrics into daily_metrics table"""
    logger = get_run_logger()
    logger.info("Loading daily metrics to database")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        # Insert or update daily metrics
        query = """
        INSERT INTO daily_metrics (
            date, total_transactions, total_amount, success_rate,
            top_payment_methods, top_countries, fraud_cases
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (date) DO UPDATE SET
            total_transactions = EXCLUDED.total_transactions,
            total_amount = EXCLUDED.total_amount,
            success_rate = EXCLUDED.success_rate,
            top_payment_methods = EXCLUDED.top_payment_methods,
            top_countries = EXCLUDED.top_countries,
            fraud_cases = EXCLUDED.fraud_cases,
            created_at = CURRENT_TIMESTAMP
        """
        
        cur.execute(query, (
            date,
            metrics.get('total_transactions', 0),
            metrics.get('total_amount', 0.0),
            metrics.get('success_rate', 0.0),
            json.dumps(metrics.get('payment_methods', {})),
            json.dumps(metrics.get('countries', {})),
            metrics.get('fraud_cases', 0)
        ))
        
        conn.commit()
        conn.close()
        
        logger.info("Successfully loaded daily metrics")
    except Exception as e:
        logger.error(f"Failed to load daily metrics: {e}")
        raise

@task
def update_audit_log(run_id: str, job_name: str, rows_processed: int, status: str, details: Optional[Dict[str, Any]] = None):
    """Update audit log with job execution details"""
    logger = get_run_logger()
    logger.info("Updating audit log")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        query = """
        INSERT INTO audit_log (run_id, job_name, started_at, finished_at, status, rows_processed, details)
        VALUES (%s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, %s, %s, %s)
        """
        
        cur.execute(query, (
            run_id,
            job_name,
            status,
            rows_processed,
            json.dumps(details or {})
        ))
        
        conn.commit()
        conn.close()
        
        logger.info("Audit log updated successfully")
    except Exception as e:
        logger.error(f"Failed to update audit log: {e}")
        raise

@flow(name="Daily Transaction Aggregation")
def daily_aggregation_flow(target_date: str = None):
    """Main flow for daily transaction aggregation"""
    if target_date is None:
        # Use today's date instead of yesterday
        target_date = datetime.now().strftime('%Y-%m-%d')
    
    logger = get_run_logger()
    logger.info(f"Starting daily aggregation for {target_date}")
    
    # Extract
    raw_data = extract_daily_data(target_date)
    
    # Transform
    metrics = calculate_metrics(raw_data)
    
    # Load
    load_daily_metrics(target_date, metrics)
    
    # Audit
    update_audit_log(
        run_id=f"daily_agg_{target_date}_{int(datetime.now().timestamp())}",
        job_name="Daily Transaction Aggregation",
        rows_processed=len(raw_data),
        status="completed",
        details={"target_date": target_date, "metrics": metrics}
    )
    
    logger.info(f"Completed daily aggregation for {target_date}")

if __name__ == "__main__":
    # For testing purposes
    daily_aggregation_flow()