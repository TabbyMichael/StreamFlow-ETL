#!/usr/bin/env python3
"""
Hourly Reconciliation Flow for Fintech Transactions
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
import json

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

# Load configuration
try:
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
def extract_hourly_data(hour_start: str, hour_end: str) -> Dict[str, Any]:
    """Extract hourly transaction data from both raw and curated tables"""
    logger = get_run_logger()
    logger.info(f"Extracting data for hour range: {hour_start} to {hour_end}")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
            
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        # Count transactions in raw_events
        raw_query = """
        SELECT COUNT(*) 
        FROM raw_events 
        WHERE received_at >= %s AND received_at < %s
        """
        cur.execute(raw_query, (hour_start, hour_end))
        raw_count = cur.fetchone()[0]
        
        # Count transactions in curated_transactions
        curated_query = """
        SELECT COUNT(*) 
        FROM curated_transactions 
        WHERE timestamp >= %s AND timestamp < %s
        """
        cur.execute(curated_query, (hour_start, hour_end))
        curated_count = cur.fetchone()[0]
        
        conn.close()
        
        result = {
            'raw_count': raw_count,
            'curated_count': curated_count,
            'hour_start': hour_start,
            'hour_end': hour_end
        }
        
        logger.info(f"Extracted counts - Raw: {raw_count}, Curated: {curated_count}")
        return result
    except Exception as e:
        logger.error(f"Failed to extract data: {e}")
        raise

@task
def reconcile_data(counts: Dict[str, Any]) -> Dict[str, Any]:
    """Reconcile data between raw and curated layers"""
    logger = get_run_logger()
    logger.info("Performing reconciliation")
    
    raw_count = counts['raw_count']
    curated_count = counts['curated_count']
    
    # Calculate reconciliation metrics
    difference = abs(raw_count - curated_count)
    reconciliation_rate = (min(raw_count, curated_count) / max(raw_count, curated_count)) * 100 if max(raw_count, curated_count) > 0 else 100
    
    is_consistent = difference == 0
    status = "consistent" if is_consistent else "inconsistent"
    
    reconciliation_result = {
        'raw_count': raw_count,
        'curated_count': curated_count,
        'difference': difference,
        'reconciliation_rate': reconciliation_rate,
        'is_consistent': is_consistent,
        'status': status,
        'hour_start': counts['hour_start'],
        'hour_end': counts['hour_end']
    }
    
    logger.info(f"Reconciliation result: {status} (Rate: {reconciliation_rate:.2f}%)")
    return reconciliation_result

@task(retries=3, retry_delay_seconds=30)
def load_reconciliation_results(results: Dict[str, Any]):
    """Load reconciliation results to audit log"""
    logger = get_run_logger()
    logger.info("Loading reconciliation results to audit log")
    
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
            str(datetime.now().timestamp()),
            "hourly_reconciliation",
            results['status'],
            results['raw_count'] + results['curated_count'],
            json.dumps(results)
        ))
        
        conn.commit()
        conn.close()
        
        logger.info("Reconciliation results loaded successfully")
    except Exception as e:
        logger.error(f"Failed to load reconciliation results: {e}")
        raise

@task
def handle_inconsistencies(results: Dict[str, Any]):
    """Handle any inconsistencies found during reconciliation"""
    logger = get_run_logger()
    
    if not results['is_consistent']:
        logger.warning(f"Inconsistency detected: {results['difference']} difference between layers")
        # In a real system, you might:
        # 1. Trigger alerts
        # 2. Initiate corrective actions
        # 3. Generate detailed discrepancy reports
        # 4. Notify stakeholders
        
        # For now, we'll just log the inconsistency
        logger.info("Inconsistency handling logic would go here")

@flow(name="Hourly Transaction Reconciliation")
def hourly_reconciliation_flow(hour: Optional[str] = None):
    """Main flow for hourly transaction reconciliation"""
    logger = get_run_logger()
    
    # Use previous hour if not provided
    if hour is None:
        hour_start = (datetime.now() - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
        hour_end = hour_start + timedelta(hours=1)
    else:
        # Parse provided hour in format 'YYYY-MM-DD HH:MM:SS'
        hour_start = datetime.strptime(hour, '%Y-%m-%d %H:%M:%S')
        hour_end = hour_start + timedelta(hours=1)
    
    hour_start_str = hour_start.strftime('%Y-%m-%d %H:%M:%S')
    hour_end_str = hour_end.strftime('%Y-%m-%d %H:%M:%S')
    
    logger.info(f"Starting hourly reconciliation for {hour_start_str} to {hour_end_str}")
    
    # Extract
    counts = extract_hourly_data(hour_start_str, hour_end_str)
    
    # Reconcile
    results = reconcile_data(counts)
    
    # Load
    load_reconciliation_results(results)
    
    # Handle inconsistencies
    handle_inconsistencies(results)
    
    logger.info(f"Completed hourly reconciliation for {hour_start_str} to {hour_end_str}")
    return results

if __name__ == "__main__":
    # For testing purposes
    hourly_reconciliation_flow()