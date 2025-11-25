#!/usr/bin/env python3
"""
Anomaly Detection for Fintech Transactions
"""

try:
    import pandas as pd
    import numpy as np
except ImportError:
    pd = None
    np = None

from typing import Dict, Any, List
from datetime import datetime
import json

def detect_amount_anomalies(data: Any, threshold: float = 2.5) -> List[Dict[str, Any]]:
    """Detect anomalous transaction amounts using statistical methods"""
    
    if pd is None or np is None:
        raise ImportError("Required dependencies not installed")
        
    if data is None or data.empty:
        return []
    
    try:
        anomalies = []
        
        # Calculate z-scores for amount_original
        amounts = data['amount_original'].dropna()
        mean_amount = amounts.mean()
        std_amount = amounts.std()
        
        if std_amount == 0:
            return []
        
        # Calculate z-scores
        z_scores = np.abs((amounts - mean_amount) / std_amount)
        
        # Find anomalies above threshold
        anomaly_indices = np.where(z_scores > threshold)[0]
        
        for idx in anomaly_indices:
            row_idx = amounts.index[idx]
            row = data.loc[row_idx]
            anomalies.append({
                'transaction_id': row['transaction_id'],
                'amount_original': row['amount_original'],
                'z_score': z_scores.iloc[idx],
                'threshold': threshold,
                'detected_at': datetime.now().isoformat(),
                'anomaly_type': 'high_amount'
            })
        
        return anomalies
    except Exception as e:
        print(f"Error detecting amount anomalies: {e}")
        return []

def detect_frequency_anomalies(data: Any, time_window_minutes: int = 60) -> List[Dict[str, Any]]:
    """Detect anomalous transaction frequencies per user"""
    
    if pd is None:
        raise ImportError("Required dependencies not installed")
        
    if data is None or data.empty:
        return []
    
    try:
        anomalies = []
        
        # Convert timestamp to datetime
        data['timestamp_dt'] = pd.to_datetime(data['timestamp'])
        
        # Group by user and time window
        data['time_window'] = data['timestamp_dt'].dt.floor(f'{time_window_minutes}T')
        user_activity = data.groupby(['user_id', 'time_window']).size().reset_index(name='count')
        
        # Calculate statistics
        mean_activity = user_activity['count'].mean()
        std_activity = user_activity['count'].std()
        
        if std_activity == 0:
            return []
        
        # Calculate z-scores
        user_activity['z_score'] = np.abs((user_activity['count'] - mean_activity) / std_activity)
        
        # Find anomalies above threshold (using 2.5 standard deviations)
        threshold = 2.5
        anomaly_rows = user_activity[user_activity['z_score'] > threshold]
        
        for _, row in anomaly_rows.iterrows():
            anomalies.append({
                'user_id': row['user_id'],
                'time_window': row['time_window'].isoformat(),
                'transaction_count': row['count'],
                'z_score': row['z_score'],
                'threshold': threshold,
                'detected_at': datetime.now().isoformat(),
                'anomaly_type': 'high_frequency'
            })
        
        return anomalies
    except Exception as e:
        print(f"Error detecting frequency anomalies: {e}")
        return []

def detect_geographic_anomalies(data: Any) -> List[Dict[str, Any]]:
    """Detect anomalous geographic patterns"""
    
    if pd is None:
        raise ImportError("Required dependencies not installed")
        
    if data is None or data.empty:
        return []
    
    try:
        anomalies = []
        
        # Detect users with transactions from multiple countries in short time
        data['timestamp_dt'] = pd.to_datetime(data['timestamp'])
        
        # Sort by user and timestamp
        user_data = data.sort_values(['user_id', 'timestamp_dt'])
        
        # For each user, check if they have transactions from different countries within 24 hours
        for user_id, group in user_data.groupby('user_id'):
            if len(group['country'].unique()) > 1:
                # Check time span
                time_span = (group['timestamp_dt'].max() - group['timestamp_dt'].min()).total_seconds() / 3600  # in hours
                
                if time_span <= 24:  # Within 24 hours
                    anomalies.append({
                        'user_id': user_id,
                        'countries': group['country'].unique().tolist(),
                        'time_span_hours': time_span,
                        'transaction_count': len(group),
                        'detected_at': datetime.now().isoformat(),
                        'anomaly_type': 'geographic_impossible_travel'
                    })
        
        return anomalies
    except Exception as e:
        print(f"Error detecting geographic anomalies: {e}")
        return []

def detect_payment_method_anomalies(data: Any) -> List[Dict[str, Any]]:
    """Detect anomalous payment method usage patterns"""
    
    if pd is None:
        raise ImportError("Required dependencies not installed")
        
    if data is None or data.empty:
        return []
    
    try:
        anomalies = []
        
        # Detect sudden changes in payment method usage
        daily_methods = data.groupby([pd.to_datetime(data['timestamp']).dt.date, 'payment_method']).size().unstack(fill_value=0)
        
        if len(daily_methods) < 2:
            return []
        
        # Calculate day-over-day changes
        daily_changes = daily_methods.pct_change().fillna(0)
        
        # Find significant changes (more than 100% increase/decrease)
        threshold = 1.0  # 100% change
        significant_changes = daily_changes[(daily_changes > threshold) | (daily_changes < -threshold)]
        
        for date, methods in significant_changes.iterrows():
            for method, change in methods.items():
                if abs(change) > threshold:
                    anomalies.append({
                        'date': str(date),
                        'payment_method': method,
                        'change_percentage': change * 100,
                        'previous_count': daily_methods.loc[daily_methods.index[daily_methods.index.get_loc(date)-1], method] 
                                       if daily_methods.index.get_loc(date) > 0 else 0,
                        'current_count': daily_methods.loc[date, method],
                        'detected_at': datetime.now().isoformat(),
                        'anomaly_type': 'payment_method_shift'
                    })
        
        return anomalies
    except Exception as e:
        print(f"Error detecting payment method anomalies: {e}")
        return []

def run_anomaly_detection(data: Any) -> Dict[str, Any]:
    """Run all anomaly detection methods and compile results"""
    
    if pd is None:
        raise ImportError("Required dependencies not installed")
        
    results = {
        'amount_anomalies': detect_amount_anomalies(data),
        'frequency_anomalies': detect_frequency_anomalies(data),
        'geographic_anomalies': detect_geographic_anomalies(data),
        'payment_method_anomalies': detect_payment_method_anomalies(data),
        'total_anomalies': 0,
        'detected_at': datetime.now().isoformat()
    }
    
    # Calculate total anomalies
    results['total_anomalies'] = (
        len(results['amount_anomalies']) +
        len(results['frequency_anomalies']) +
        len(results['geographic_anomalies']) +
        len(results['payment_method_anomalies'])
    )
    
    return results

def create_anomaly_report(anomaly_results: Dict[str, Any]) -> str:
    """Create a human-readable anomaly detection report"""
    
    report = []
    report.append("=== Anomaly Detection Report ===")
    report.append(f"Report Generated: {anomaly_results.get('detected_at', 'N/A')}")
    report.append(f"Total Anomalies Detected: {anomaly_results.get('total_anomalies', 0)}")
    
    # Amount anomalies
    amount_anomalies = anomaly_results.get('amount_anomalies', [])
    report.append(f"\n=== High Amount Anomalies ({len(amount_anomalies)}) ===")
    if amount_anomalies:
        for anomaly in amount_anomalies[:5]:  # Show first 5
            report.append(f"- Transaction {anomaly['transaction_id']}: "
                         f"${anomaly['amount_original']:.2f} (z-score: {anomaly['z_score']:.2f})")
        if len(amount_anomalies) > 5:
            report.append(f"... and {len(amount_anomalies) - 5} more")
    else:
        report.append("No high amount anomalies detected")
    
    # Frequency anomalies
    frequency_anomalies = anomaly_results.get('frequency_anomalies', [])
    report.append(f"\n=== High Frequency Anomalies ({len(frequency_anomalies)}) ===")
    if frequency_anomalies:
        for anomaly in frequency_anomalies[:5]:  # Show first 5
            report.append(f"- User {anomaly['user_id']}: "
                         f"{anomaly['transaction_count']} transactions in {anomaly['time_window']}")
        if len(frequency_anomalies) > 5:
            report.append(f"... and {len(frequency_anomalies) - 5} more")
    else:
        report.append("No high frequency anomalies detected")
    
    # Geographic anomalies
    geographic_anomalies = anomaly_results.get('geographic_anomalies', [])
    report.append(f"\n=== Geographic Anomalies ({len(geographic_anomalies)}) ===")
    if geographic_anomalies:
        for anomaly in geographic_anomalies[:5]:  # Show first 5
            report.append(f"- User {anomaly['user_id']}: "
                         f"{len(anomaly['countries'])} countries in {anomaly['time_span_hours']:.1f} hours")
        if len(geographic_anomalies) > 5:
            report.append(f"... and {len(geographic_anomalies) - 5} more")
    else:
        report.append("No geographic anomalies detected")
    
    # Payment method anomalies
    payment_anomalies = anomaly_results.get('payment_method_anomalies', [])
    report.append(f"\n=== Payment Method Anomalies ({len(payment_anomalies)}) ===")
    if payment_anomalies:
        for anomaly in payment_anomalies[:5]:  # Show first 5
            report.append(f"- {anomaly['payment_method']}: "
                         f"{anomaly['change_percentage']:.1f}% change on {anomaly['date']}")
        if len(payment_anomalies) > 5:
            report.append(f"... and {len(payment_anomalies) - 5} more")
    else:
        report.append("No payment method anomalies detected")
    
    return "\n".join(report)

# Example usage
if __name__ == "__main__":
    # This would typically be called from other modules
    print("Anomaly detection functions defined")
    print("Use run_anomaly_detection() to detect anomalies in your transaction data")