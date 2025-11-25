#!/usr/bin/env python3
"""
Data Extraction Utilities for Batch Processing
"""

try:
    import psycopg2
    import pandas as pd
    import yaml
except ImportError as e:
    print(f"Missing dependencies: {e}")
    exit(1)

from typing import Dict, Any, Optional
from datetime import datetime, timedelta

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

def extract_raw_events(start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
    """
    Extract raw events from the staging database
    
    Args:
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format
        
    Returns:
        pd.DataFrame: Raw events data
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        
        # Build query with date filters
        query = "SELECT * FROM raw_events"
        params = []
        
        if start_date or end_date:
            query += " WHERE "
            conditions = []
            
            if start_date:
                conditions.append("received_at >= %s")
                params.append(start_date)
                
            if end_date:
                conditions.append("received_at <= %s")
                params.append(end_date)
                
            query += " AND ".join(conditions)
            
        query += " ORDER BY received_at"
        
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        
        return df
        
    except Exception as e:
        print(f"Error extracting raw events: {e}")
        return pd.DataFrame()

def extract_curated_transactions(start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
    """
    Extract curated transactions from the warehouse
    
    Args:
        start_date (str, optional): Start date in YYYY-MM-DD format
        end_date (str, optional): End date in YYYY-MM-DD format
        
    Returns:
        pd.DataFrame: Curated transactions data
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        
        # Build query with date filters
        query = "SELECT * FROM curated_transactions"
        params = []
        
        if start_date or end_date:
            query += " WHERE "
            conditions = []
            
            if start_date:
                conditions.append("timestamp >= %s")
                params.append(start_date)
                
            if end_date:
                conditions.append("timestamp <= %s")
                params.append(end_date)
                
            query += " AND ".join(conditions)
            
        query += " ORDER BY timestamp"
        
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        
        return df
        
    except Exception as e:
        print(f"Error extracting curated transactions: {e}")
        return pd.DataFrame()

def extract_daily_metrics(date: Optional[str] = None) -> pd.DataFrame:
    """
    Extract daily metrics from the warehouse
    
    Args:
        date (str, optional): Specific date in YYYY-MM-DD format
        
    Returns:
        pd.DataFrame: Daily metrics data
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        
        # Build query with date filter
        query = "SELECT * FROM daily_metrics"
        params = []
        
        if date:
            query += " WHERE date = %s"
            params.append(date)
            
        query += " ORDER BY date"
        
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        
        return df
        
    except Exception as e:
        print(f"Error extracting daily metrics: {e}")
        return pd.DataFrame()

def extract_unprocessed_raw_events(cutoff_hours: int = 24) -> pd.DataFrame:
    """
    Extract unprocessed raw events older than cutoff hours
    
    Args:
        cutoff_hours (int): Hours threshold for considering data as late
        
    Returns:
        pd.DataFrame: Unprocessed raw events
    """
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        
        # Calculate cutoff date
        cutoff_date = datetime.now() - timedelta(hours=cutoff_hours)
        
        query = """
        SELECT * FROM raw_events 
        WHERE processed = FALSE AND received_at < %s
        ORDER BY received_at
        """
        
        df = pd.read_sql_query(query, conn, params=[cutoff_date])
        conn.close()
        
        return df
        
    except Exception as e:
        print(f"Error extracting unprocessed raw events: {e}")
        return pd.DataFrame()

# Example usage
if __name__ == "__main__":
    print("Data Extraction Utilities")
    print("Available functions:")
    print("- extract_raw_events(start_date, end_date)")
    print("- extract_curated_transactions(start_date, end_date)")
    print("- extract_daily_metrics(date)")
    print("- extract_unprocessed_raw_events(cutoff_hours)")