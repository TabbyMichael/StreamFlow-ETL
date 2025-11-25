#!/usr/bin/env python3
"""
Late Data Handler Flow for Fintech Transactions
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
def identify_late_data(cutoff_date: str = None) -> Dict[str, Any]:
    """Identify late-arriving data in raw_events table"""
    logger = get_run_logger()
    logger.info(f"Identifying late data (cutoff date: {cutoff_date})")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
            
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        # Find unprocessed raw events (ignore cutoff date for local testing)
        if cutoff_date:
            query = """
            SELECT id, event_id, source, payload, metadata, received_at
            FROM raw_events
            WHERE processed = FALSE AND received_at < %s
            ORDER BY received_at ASC
            LIMIT 1000  -- Process in batches
            """
            cur.execute(query, (cutoff_date,))
        else:
            query = """
            SELECT id, event_id, source, payload, metadata, received_at
            FROM raw_events
            WHERE processed = FALSE
            ORDER BY received_at ASC
            LIMIT 1000  -- Process in batches
            """
            cur.execute(query)
            
        rows = cur.fetchall()
        
        # Get column names
        columns = [desc[0] for desc in cur.description]
        
        conn.close()
        
        # Convert to list of dictionaries
        late_data = [dict(zip(columns, row)) for row in rows]
        
        logger.info(f"Identified {len(late_data)} unprocessed records")
        return {
            'late_data': late_data,
            'count': len(late_data),
            'cutoff_date': cutoff_date
        }
    except Exception as e:
        logger.error(f"Failed to identify late data: {e}")
        raise

@task
def process_late_data(late_data_info: Dict[str, Any]) -> Dict[str, Any]:
    """Process late-arriving data and move to curated layer"""
    logger = get_run_logger()
    logger.info(f"Processing {late_data_info['count']} late data records")
    
    if late_data_info['count'] == 0:
        logger.info("No late data to process")
        return {
            'processed_count': 0,
            'success_count': 0,
            'error_count': 0,
            'errors': []
        }
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
            
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        success_count = 0
        error_count = 0
        errors = []
        
        for record in late_data_info['late_data']:
            try:
                payload = record['payload']
                
                # Insert into curated_transactions (upsert to handle duplicates)
                upsert_query = """
                INSERT INTO curated_transactions (
                    transaction_id, user_id, timestamp, currency_from, currency_to,
                    exchange_rate, amount_original, amount_converted, payment_method,
                    status, country, risk_score, device_type
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO UPDATE SET
                    user_id = EXCLUDED.user_id,
                    timestamp = EXCLUDED.timestamp,
                    currency_from = EXCLUDED.currency_from,
                    currency_to = EXCLUDED.currency_to,
                    exchange_rate = EXCLUDED.exchange_rate,
                    amount_original = EXCLUDED.amount_original,
                    amount_converted = EXCLUDED.amount_converted,
                    payment_method = EXCLUDED.payment_method,
                    status = EXCLUDED.status,
                    country = EXCLUDED.country,
                    risk_score = EXCLUDED.risk_score,
                    device_type = EXCLUDED.device_type,
                    updated_at = CURRENT_TIMESTAMP
                """
                
                cur.execute(upsert_query, (
                    payload.get('transaction_id'),
                    payload.get('user_id'),
                    payload.get('timestamp'),
                    payload.get('currency_from'),
                    payload.get('currency_to'),
                    payload.get('exchange_rate'),
                    payload.get('amount_original'),
                    payload.get('amount_converted'),
                    payload.get('payment_method'),
                    payload.get('status'),
                    payload.get('country'),
                    payload.get('risk_score', 0),
                    payload.get('device_type')
                ))
                
                # Mark as processed in raw_events
                update_query = """
                UPDATE raw_events 
                SET processed = TRUE 
                WHERE id = %s
                """
                cur.execute(update_query, (record['id'],))
                
                success_count += 1
                
            except Exception as e:
                error_count += 1
                errors.append({
                    'record_id': record['id'],
                    'error': str(e)
                })
                logger.error(f"Error processing record {record['id']}: {e}")
        
        conn.commit()
        conn.close()
        
        result = {
            'processed_count': late_data_info['count'],
            'success_count': success_count,
            'error_count': error_count,
            'errors': errors
        }
        
        logger.info(f"Processed late data: {success_count} successful, {error_count} errors")
        return result
    except Exception as e:
        logger.error(f"Failed to process late data: {e}")
        raise

@task(retries=3, retry_delay_seconds=30)
def update_lineage(processed_info: Dict[str, Any]):
    """Update lineage tracking for late data processing"""
    logger = get_run_logger()
    logger.info("Updating lineage for late data processing")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
            
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        query = """
        INSERT INTO lineage (
            upstream_table, downstream_table, job_name, 
            transformation_logic, notes
        ) VALUES (%s, %s, %s, %s, %s)
        """
        
        cur.execute(query, (
            "raw_events",
            "curated_transactions",
            "late_data_handler",
            "late_arrival_processing",
            f"Processed {processed_info['processed_count']} late records "
            f"({processed_info['success_count']} success, {processed_info['error_count']} errors)"
        ))
        
        conn.commit()
        conn.close()
        
        logger.info("Lineage updated successfully")
    except Exception as e:
        logger.error(f"Failed to update lineage: {e}")
        raise

@task
def generate_late_data_report(processed_info: Dict[str, Any]):
    """Generate report on late data processing"""
    logger = get_run_logger()
    logger.info("Generating late data processing report")
    
    report = {
        'timestamp': datetime.now().isoformat(),
        'processed_count': processed_info['processed_count'],
        'success_count': processed_info['success_count'],
        'error_count': processed_info['error_count'],
        'success_rate': (processed_info['success_count'] / processed_info['processed_count']) * 100 
                        if processed_info['processed_count'] > 0 else 100,
        'errors': processed_info['errors']
    }
    
    # In a real system, you might save this to a file or database
    logger.info(f"Late data report: {json.dumps(report, indent=2)}")
    return report

@task(retries=3, retry_delay_seconds=60)
def update_audit_log(run_id: str, job_name: str, rows_processed: int,
                     status: str, details: Dict[str, Any]):
    """Update audit log for late data processing"""
    logger = get_run_logger()
    logger.info("Updating audit log for late data processing")
    
    try:
        if psycopg2 is None:
            raise ImportError("psycopg2 not installed")
            
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        query = """
        INSERT INTO audit_log (
            run_id, job_name, rows_processed, status, details
        ) VALUES (%s, %s, %s, %s, %s)
        """
        
        cur.execute(query, (
            run_id,
            job_name,
            rows_processed,
            status,
            json.dumps(details)
        ))
        
        conn.commit()
        conn.close()
        
        logger.info("Audit log updated successfully")
    except Exception as e:
        logger.error(f"Failed to update audit log: {e}")
        raise

@flow(name="Late Data Handler")
def late_data_handler_flow(cutoff_hours: int = 24):
    """Main flow for handling late-arriving data"""
    logger = get_run_logger()
    
    # For local testing, process all unprocessed data
    cutoff_date = None
    
    logger.info(f"Starting late data handler for data older than {cutoff_hours} hours (before {cutoff_date})")
    
    # Identify
    late_data_info = identify_late_data(cutoff_date)
    
    # Process
    processing_result = process_late_data(late_data_info)
    
    # Report
    report = generate_late_data_report(processing_result)
    
    # Audit
    update_audit_log(
        run_id=f"late_data_{int(datetime.now().timestamp())}",
        job_name="Late Data Handler",
        rows_processed=processing_result['processed_count'],
        status="completed",
        details=report
    )
    
    logger.info(f"Completed late data handler. Processed {processing_result['processed_count']} records")

if __name__ == "__main__":
    # For testing purposes
    late_data_handler_flow()