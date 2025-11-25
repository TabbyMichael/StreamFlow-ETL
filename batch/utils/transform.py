#!/usr/bin/env python3
"""
Data Transformation Utilities for Batch Processing
"""

try:
    import pandas as pd
    import numpy as np
except ImportError as e:
    print(f"Missing dependencies: {e}")
    exit(1)

from typing import Dict, Any
from datetime import datetime
import json

def transform_raw_to_curated(raw_df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform raw events to curated transactions
    
    Args:
        raw_df (pd.DataFrame): Raw events data
        
    Returns:
        pd.DataFrame: Curated transactions data
    """
    if raw_df.empty:
        return pd.DataFrame()
    
    try:
        # Create a copy to avoid modifying original data
        curated_df = pd.DataFrame()
        
        # Extract payload fields
        payload_df = pd.json_normalize(raw_df['payload'])
        
        # Extract metadata fields (optional)
        metadata_df = pd.json_normalize(raw_df['metadata']).add_prefix('meta_')
        
        # Combine all fields
        curated_df = pd.concat([
            raw_df[['event_id', 'source', 'event_type', 'schema_version', 'received_at']],
            payload_df,
            metadata_df
        ], axis=1)
        
        # Rename fields to match curated_transactions table schema
        column_mapping = {
            'event_id': 'transaction_id',  # Using event_id as transaction_id
            'received_at': 'created_at',
            'payload.transaction_id': 'transaction_id',
            'payload.user_id': 'user_id',
            'payload.timestamp': 'timestamp',
            'payload.currency_from': 'currency_from',
            'payload.currency_to': 'currency_to',
            'payload.exchange_rate': 'exchange_rate',
            'payload.amount_original': 'amount_original',
            'payload.amount_converted': 'amount_converted',
            'payload.payment_method': 'payment_method',
            'payload.status': 'status',
            'payload.country': 'country',
            'payload.risk_score': 'risk_score',
            'payload.device_type': 'device_type'
        }
        
        # Apply column mapping where columns exist
        for old_name, new_name in column_mapping.items():
            if old_name in curated_df.columns:
                curated_df = curated_df.rename(columns={old_name: new_name})
        
        # Add updated_at timestamp
        curated_df['updated_at'] = datetime.now()
        
        # Ensure required columns exist with proper data types
        required_columns = [
            'transaction_id', 'user_id', 'timestamp', 'currency_from', 
            'currency_to', 'exchange_rate', 'amount_original', 
            'amount_converted', 'payment_method', 'status', 'country'
        ]
        
        for col in required_columns:
            if col not in curated_df.columns:
                curated_df[col] = None
        
        # Convert timestamp to datetime
        if 'timestamp' in curated_df.columns:
            curated_df['timestamp'] = pd.to_datetime(curated_df['timestamp'], errors='coerce')
        
        # Convert numeric fields
        numeric_columns = ['exchange_rate', 'amount_original', 'amount_converted', 'risk_score']
        for col in numeric_columns:
            if col in curated_df.columns:
                curated_df[col] = pd.to_numeric(curated_df[col], errors='coerce')
        
        return curated_df
        
    except Exception as e:
        print(f"Error transforming raw to curated data: {e}")
        return pd.DataFrame()

def aggregate_daily_metrics(transactions_df: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate daily metrics from transactions data
    
    Args:
        transactions_df (pd.DataFrame): Transactions data
        
    Returns:
        pd.DataFrame: Daily metrics data
    """
    if transactions_df.empty:
        return pd.DataFrame()
    
    try:
        # Convert timestamp to date
        transactions_df['date'] = pd.to_datetime(transactions_df['timestamp']).dt.date
        
        # Group by date and calculate metrics
        daily_metrics = transactions_df.groupby('date').agg({
            'transaction_id': 'count',
            'amount_converted': ['sum', 'mean'],
            'status': lambda x: (x == 'success').sum() / len(x) if len(x) > 0 else 0
        }).reset_index()
        
        # Flatten column names
        daily_metrics.columns = ['date', 'total_transactions', 'total_amount', 'avg_amount', 'success_rate']
        
        # Calculate additional metrics
        payment_methods = transactions_df.groupby(['date', 'payment_method']).size().unstack(fill_value=0)
        countries = transactions_df.groupby(['date', 'country']).size().unstack(fill_value=0)
        
        # Convert to JSON for storage
        daily_metrics['top_payment_methods'] = payment_methods.apply(
            lambda row: json.dumps(row.to_dict()), axis=1
        )
        daily_metrics['top_countries'] = countries.apply(
            lambda row: json.dumps(row.to_dict()), axis=1
        )
        
        # Count fraud cases (simplified)
        fraud_data = transactions_df[transactions_df.get('risk_score', pd.Series([0]*len(transactions_df))) > 80]
        fraud_counts = fraud_data.groupby('date').size().reset_index(name='fraud_cases')
        
        # Merge fraud counts
        daily_metrics = daily_metrics.merge(fraud_counts, on='date', how='left')
        daily_metrics['fraud_cases'] = daily_metrics['fraud_cases'].fillna(0).astype(int)
        
        # Add created_at timestamp
        daily_metrics['created_at'] = datetime.now()
        
        return daily_metrics
        
    except Exception as e:
        print(f"Error aggregating daily metrics: {e}")
        return pd.DataFrame()

def detect_fraud_signals(transactions_df: pd.DataFrame) -> pd.DataFrame:
    """
    Detect fraud signals from transactions data
    
    Args:
        transactions_df (pd.DataFrame): Transactions data
        
    Returns:
        pd.DataFrame: Fraud signals data
    """
    if transactions_df.empty:
        return pd.DataFrame()
    
    try:
        fraud_signals = []
        
        # High amount anomalies
        if 'amount_converted' in transactions_df.columns:
            mean_amount = transactions_df['amount_converted'].mean()
            std_amount = transactions_df['amount_converted'].std()
            
            if std_amount > 0:
                threshold = mean_amount + (2.5 * std_amount)  # 2.5 standard deviations
                high_amount_fraud = transactions_df[transactions_df['amount_converted'] > threshold]
                
                for _, row in high_amount_fraud.iterrows():
                    fraud_signals.append({
                        'transaction_id': row.get('transaction_id', ''),
                        'signal_type': 'high_amount',
                        'signal_value': str(row['amount_converted']),
                        'risk_score': min(100, (row['amount_converted'] - mean_amount) / std_amount * 20),
                        'detected_at': datetime.now()
                    })
        
        # Geographic anomalies (impossible travel)
        if 'user_id' in transactions_df.columns and 'country' in transactions_df.columns and 'timestamp' in transactions_df.columns:
            transactions_df['timestamp_dt'] = pd.to_datetime(transactions_df['timestamp'])
            user_groups = transactions_df.groupby('user_id')
            
            for user_id, group in user_groups:
                if len(group['country'].unique()) > 1:
                    # Check time span
                    time_span = (group['timestamp_dt'].max() - group['timestamp_dt'].min()).total_seconds() / 3600  # in hours
                    
                    if time_span <= 24:  # Within 24 hours
                        for _, row in group.iterrows():
                            fraud_signals.append({
                                'transaction_id': row.get('transaction_id', ''),
                                'signal_type': 'geographic_impossible_travel',
                                'signal_value': f"{len(group['country'].unique())} countries in {time_span:.1f} hours",
                                'risk_score': min(100, 80 + (24 - time_span)),  # Higher risk for shorter time spans
                                'detected_at': datetime.now()
                            })
        
        # Convert to DataFrame
        fraud_df = pd.DataFrame(fraud_signals)
        
        # Add resolved columns
        if not fraud_df.empty:
            fraud_df['resolved'] = False
            fraud_df['resolved_at'] = None
        
        return fraud_df
        
    except Exception as e:
        print(f"Error detecting fraud signals: {e}")
        return pd.DataFrame()

def enrich_user_data(transactions_df: pd.DataFrame, user_data: Dict[str, Any]) -> pd.DataFrame:
    """
    Enrich transactions with user data
    
    Args:
        transactions_df (pd.DataFrame): Transactions data
        user_data (Dict[str, Any]): User data to enrich with
        
    Returns:
        pd.DataFrame: Enriched transactions data
    """
    if transactions_df.empty:
        return pd.DataFrame()
    
    try:
        # Convert user_data to DataFrame if it's a dictionary
        if isinstance(user_data, dict):
            user_df = pd.DataFrame.from_dict(user_data, orient='index').reset_index()
            user_df = user_df.rename(columns={'index': 'user_id'})
        else:
            user_df = user_data
        
        # Merge with transactions
        enriched_df = transactions_df.merge(user_df, on='user_id', how='left')
        
        return enriched_df
        
    except Exception as e:
        print(f"Error enriching user data: {e}")
        return transactions_df

# Example usage
if __name__ == "__main__":
    print("Data Transformation Utilities")
    print("Available functions:")
    print("- transform_raw_to_curated(raw_df)")
    print("- aggregate_daily_metrics(transactions_df)")
    print("- detect_fraud_signals(transactions_df)")
    print("- enrich_user_data(transactions_df, user_data)")