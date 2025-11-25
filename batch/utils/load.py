#!/usr/bin/env python3
"""
Data Loading Utilities for Batch Processing
"""

try:
    import psycopg2
    import pandas as pd
    import yaml
    import json
    from datetime import datetime
except ImportError as e:
    print(f"Missing dependencies: {e}")
    exit(1)

from typing import Dict, Any, Optional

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

def load_curated_transactions(transactions_df: pd.DataFrame) -> Dict[str, Any]:
    """
    Load curated transactions to database with upsert logic
    
    Args:
        transactions_df (pd.DataFrame): Curated transactions data
        
    Returns:
        Dict[str, Any]: Load result with statistics
    """
    if transactions_df.empty:
        return {'success': True, 'rows_inserted': 0, 'rows_updated': 0, 'error': None}
    
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        rows_inserted = 0
        rows_updated = 0
        errors = []
        
        for _, row in transactions_df.iterrows():
            try:
                # Prepare data for insertion
                data = {
                    'transaction_id': row.get('transaction_id'),
                    'user_id': row.get('user_id'),
                    'timestamp': row.get('timestamp'),
                    'currency_from': row.get('currency_from'),
                    'currency_to': row.get('currency_to'),
                    'exchange_rate': row.get('exchange_rate'),
                    'amount_original': row.get('amount_original'),
                    'amount_converted': row.get('amount_converted'),
                    'payment_method': row.get('payment_method'),
                    'status': row.get('status'),
                    'country': row.get('country'),
                    'risk_score': row.get('risk_score', 0),
                    'device_type': row.get('device_type')
                }
                
                # Upsert query
                upsert_query = """
                INSERT INTO curated_transactions (
                    transaction_id, user_id, timestamp, currency_from, currency_to,
                    exchange_rate, amount_original, amount_converted, payment_method,
                    status, country, risk_score, device_type
                ) VALUES (%(transaction_id)s, %(user_id)s, %(timestamp)s, %(currency_from)s, 
                         %(currency_to)s, %(exchange_rate)s, %(amount_original)s, 
                         %(amount_converted)s, %(payment_method)s, %(status)s, 
                         %(country)s, %(risk_score)s, %(device_type)s)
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
                
                cur.execute(upsert_query, data)
                
                # Check if row was inserted or updated
                if cur.rowcount > 0:
                    if "ON CONFLICT" in cur.statusmessage:
                        rows_updated += 1
                    else:
                        rows_inserted += 1
                        
            except Exception as e:
                errors.append(f"Error loading transaction {row.get('transaction_id', 'unknown')}: {e}")
        
        conn.commit()
        conn.close()
        
        return {
            'success': len(errors) == 0,
            'rows_inserted': rows_inserted,
            'rows_updated': rows_updated,
            'errors': errors,
            'total_rows': len(transactions_df)
        }
        
    except Exception as e:
        return {
            'success': False,
            'rows_inserted': 0,
            'rows_updated': 0,
            'errors': [str(e)],
            'total_rows': len(transactions_df)
        }

def load_daily_metrics(metrics_df: pd.DataFrame) -> Dict[str, Any]:
    """
    Load daily metrics to database
    
    Args:
        metrics_df (pd.DataFrame): Daily metrics data
        
    Returns:
        Dict[str, Any]: Load result with statistics
    """
    if metrics_df.empty:
        return {'success': True, 'rows_inserted': 0, 'rows_updated': 0, 'error': None}
    
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        rows_inserted = 0
        rows_updated = 0
        errors = []
        
        for _, row in metrics_df.iterrows():
            try:
                # Prepare data for insertion
                data = {
                    'date': row.get('date'),
                    'total_transactions': row.get('total_transactions', 0),
                    'total_amount': row.get('total_amount', 0.0),
                    'success_rate': row.get('success_rate', 0.0),
                    'avg_amount': row.get('avg_amount', 0.0),
                    'top_payment_methods': row.get('top_payment_methods', '{}'),
                    'top_countries': row.get('top_countries', '{}'),
                    'fraud_cases': row.get('fraud_cases', 0)
                }
                
                # Upsert query
                upsert_query = """
                INSERT INTO daily_metrics (
                    date, total_transactions, total_amount, success_rate,
                    avg_amount, top_payment_methods, top_countries, fraud_cases
                ) VALUES (
                    %(date)s, %(total_transactions)s, %(total_amount)s, %(success_rate)s,
                    %(avg_amount)s, %(top_payment_methods)s, %(top_countries)s, %(fraud_cases)s
                )
                ON CONFLICT (date) DO UPDATE SET
                    total_transactions = EXCLUDED.total_transactions,
                    total_amount = EXCLUDED.total_amount,
                    success_rate = EXCLUDED.success_rate,
                    avg_amount = EXCLUDED.avg_amount,
                    top_payment_methods = EXCLUDED.top_payment_methods,
                    top_countries = EXCLUDED.top_countries,
                    fraud_cases = EXCLUDED.fraud_cases,
                    created_at = CURRENT_TIMESTAMP
                """
                
                cur.execute(upsert_query, data)
                
                # Check if row was inserted or updated
                if cur.rowcount > 0:
                    if "ON CONFLICT" in cur.statusmessage:
                        rows_updated += 1
                    else:
                        rows_inserted += 1
                        
            except Exception as e:
                errors.append(f"Error loading metrics for {row.get('date', 'unknown')}: {e}")
        
        conn.commit()
        conn.close()
        
        return {
            'success': len(errors) == 0,
            'rows_inserted': rows_inserted,
            'rows_updated': rows_updated,
            'errors': errors,
            'total_rows': len(metrics_df)
        }
        
    except Exception as e:
        return {
            'success': False,
            'rows_inserted': 0,
            'rows_updated': 0,
            'errors': [str(e)],
            'total_rows': len(metrics_df)
        }

def load_fraud_signals(fraud_df: pd.DataFrame) -> Dict[str, Any]:
    """
    Load fraud signals to database
    
    Args:
        fraud_df (pd.DataFrame): Fraud signals data
        
    Returns:
        Dict[str, Any]: Load result with statistics
    """
    if fraud_df.empty:
        return {'success': True, 'rows_inserted': 0, 'error': None}
    
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        rows_inserted = 0
        errors = []
        
        for _, row in fraud_df.iterrows():
            try:
                # Prepare data for insertion
                data = {
                    'transaction_id': row.get('transaction_id'),
                    'signal_type': row.get('signal_type'),
                    'signal_value': row.get('signal_value'),
                    'risk_score': row.get('risk_score', 0),
                    'detected_at': row.get('detected_at')
                }
                
                # Insert query (no upsert needed for fraud signals)
                insert_query = """
                INSERT INTO fraud_signals (
                    transaction_id, signal_type, signal_value, risk_score, detected_at
                ) VALUES (
                    %(transaction_id)s, %(signal_type)s, %(signal_value)s, 
                    %(risk_score)s, %(detected_at)s
                )
                """
                
                cur.execute(insert_query, data)
                rows_inserted += 1
                        
            except Exception as e:
                # Skip duplicates (transaction_id + signal_type combination should be unique)
                if "duplicate key" not in str(e).lower():
                    errors.append(f"Error loading fraud signal for {row.get('transaction_id', 'unknown')}: {e}")
        
        conn.commit()
        conn.close()
        
        return {
            'success': len(errors) == 0,
            'rows_inserted': rows_inserted,
            'errors': errors,
            'total_rows': len(fraud_df)
        }
        
    except Exception as e:
        return {
            'success': False,
            'rows_inserted': 0,
            'errors': [str(e)],
            'total_rows': len(fraud_df)
        }

def update_raw_events_processed_status(event_ids: list, processed: bool = True) -> Dict[str, Any]:
    """
    Update processed status of raw events
    
    Args:
        event_ids (list): List of event IDs to update
        processed (bool): Processed status to set
        
    Returns:
        Dict[str, Any]: Update result
    """
    if not event_ids:
        return {'success': True, 'rows_updated': 0, 'error': None}
    
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        # Update query
        update_query = """
        UPDATE raw_events 
        SET processed = %s 
        WHERE event_id = ANY(%s)
        """
        
        cur.execute(update_query, (processed, event_ids))
        rows_updated = cur.rowcount
        
        conn.commit()
        conn.close()
        
        return {
            'success': True,
            'rows_updated': rows_updated,
            'error': None
        }
        
    except Exception as e:
        return {
            'success': False,
            'rows_updated': 0,
            'error': str(e)
        }

def log_audit_entry(job_name: str, status: str, rows_processed: int, details: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Log audit entry for ETL job execution
    
    Args:
        job_name (str): Name of the job
        status (str): Job status (success, failed, running)
        rows_processed (int): Number of rows processed
        details (Dict[str, Any], optional): Additional details
        
    Returns:
        Dict[str, Any]: Log result
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        
        # Insert query
        insert_query = """
        INSERT INTO audit_log (run_id, job_name, started_at, finished_at, status, rows_processed, details)
        VALUES (%s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, %s, %s, %s)
        """
        
        cur.execute(insert_query, (
            str(datetime.now().timestamp()),
            job_name,
            status,
            rows_processed,
            json.dumps(details or {})
        ))
        
        conn.commit()
        conn.close()
        
        return {
            'success': True,
            'error': None
        }
        
    except Exception as e:
        return {
            'success': False,
            'error': str(e)
        }

# Example usage
if __name__ == "__main__":
    print("Data Loading Utilities")
    print("Available functions:")
    print("- load_curated_transactions(transactions_df)")
    print("- load_daily_metrics(metrics_df)")
    print("- load_fraud_signals(fraud_df)")
    print("- update_raw_events_processed_status(event_ids, processed)")
    print("- log_audit_entry(job_name, status, rows_processed, details)")