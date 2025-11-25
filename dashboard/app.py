#!/usr/bin/env python3
"""
Streamlit Dashboard for Fintech ETL Pipeline Monitoring
"""

try:
    import streamlit as st
    import pandas as pd
    import plotly.express as px
    import plotly.graph_objects as go
    from datetime import datetime, timedelta
    import psycopg2
    import yaml
    import time
    import json
except ImportError as e:
    print(f"Missing dependencies: {e}")
    print("Please install required packages: pip install streamlit pandas plotly psycopg2-binary pyyaml")
    exit(1)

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
        # Default configuration if no file found
        config = {
            'database': {
                'host': 'localhost',
                'port': 5432,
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

# Initialize database connection
@st.cache_resource
def init_connection():
    return psycopg2.connect(**DB_CONFIG)

def run_query(query, params=None):
    try:
        conn = init_connection()
        df = pd.read_sql_query(query, conn, params=params)
        return df
    except Exception as e:
        st.error(f"Database query error: {e}")
        return pd.DataFrame()

# Streamlit app
def main():
    st.set_page_config(
        page_title="Fintech ETL Pipeline Dashboard",
        page_icon="📊",
        layout="wide"
    )
    
    st.title("📊 Fintech ETL Pipeline Monitoring Dashboard")
    
    # Sidebar
    st.sidebar.header("Controls")
    refresh_interval = st.sidebar.slider("Refresh Interval (seconds)", 5, 60, 10)
    date_range = st.sidebar.date_input("Date Range", [datetime.now() - timedelta(days=7), datetime.now()])
    
    # Auto-refresh
    st.sidebar.button("Refresh Now")
    st.sidebar.checkbox("Auto-refresh", value=True)
    
    # Create tabs
    tab1, tab2, tab3, tab4 = st.tabs(["Overview", "Transactions", "Metrics", "System"])
    
    # Overview Tab
    with tab1:
        st.header("Pipeline Overview")
        
        # Key metrics
        col1, col2, col3, col4 = st.columns(4)
        
        # Get metrics
        total_transactions = run_query("SELECT COUNT(*) as count FROM curated_transactions")
        total_fraud = run_query("SELECT COUNT(*) as count FROM fraud_signals WHERE resolved = FALSE")
        daily_avg = run_query("SELECT AVG(total_transactions) as avg FROM daily_metrics")
        success_rate = run_query("""
            SELECT 
                COUNT(CASE WHEN status = 'success' THEN 1 END) * 100.0 / COUNT(*) as rate
            FROM curated_transactions
        """)
        
        with col1:
            st.metric(
                "Total Transactions", 
                f"{total_transactions['count'].iloc[0] if not total_transactions.empty else 0:,}"
            )
        
        with col2:
            st.metric(
                "Fraud Cases", 
                f"{total_fraud['count'].iloc[0] if not total_fraud.empty else 0}",
                delta="-2%" if not total_fraud.empty and total_fraud['count'].iloc[0] > 0 else ""
            )
        
        with col3:
            avg_value = daily_avg['avg'].iloc[0] if not daily_avg.empty and daily_avg['avg'].iloc[0] is not None else 0
            st.metric(
                "Daily Average", 
                f"{avg_value:,.0f}"
            )
        
        with col4:
            rate_value = success_rate['rate'].iloc[0] if not success_rate.empty and success_rate['rate'].iloc[0] is not None else 0
            st.metric(
                "Success Rate", 
                f"{rate_value:.1f}%",
                delta="+0.5%" if not success_rate.empty and success_rate['rate'].iloc[0] is not None else ""
            )
        
        # Recent transactions
        st.subheader("Recent Transactions")
        recent_transactions = run_query("""
            SELECT transaction_id, user_id, amount_converted, currency_to, status, timestamp
            FROM curated_transactions
            ORDER BY timestamp DESC
            LIMIT 10
        """)
        
        if not recent_transactions.empty:
            st.dataframe(recent_transactions, use_container_width=True)
        else:
            st.info("No recent transactions found")
    
    # Transactions Tab
    with tab2:
        st.header("Transaction Analysis")
        
        # Date filter
        start_date = date_range[0] if len(date_range) > 0 else datetime.now() - timedelta(days=7)
        end_date = date_range[1] if len(date_range) > 1 else datetime.now()
        
        # Transaction volume over time
        st.subheader("Transaction Volume")
        volume_data = run_query("""
            SELECT DATE(timestamp) as date, COUNT(*) as volume
            FROM curated_transactions
            WHERE timestamp BETWEEN %s AND %s
            GROUP BY DATE(timestamp)
            ORDER BY date
        """, (start_date, end_date))
        
        if not volume_data.empty:
            fig = px.line(volume_data, x='date', y='volume', title='Daily Transaction Volume')
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No transaction volume data available")
        
        # Payment method distribution
        st.subheader("Payment Method Distribution")
        payment_data = run_query("""
            SELECT payment_method, COUNT(*) as count
            FROM curated_transactions
            WHERE timestamp BETWEEN %s AND %s
            GROUP BY payment_method
            ORDER BY count DESC
        """, (start_date, end_date))
        
        if not payment_data.empty:
            fig = px.pie(payment_data, values='count', names='payment_method', title='Payment Methods')
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No payment method data available")
        
        # Geographic distribution
        st.subheader("Geographic Distribution")
        geo_data = run_query("""
            SELECT country, COUNT(*) as count
            FROM curated_transactions
            WHERE timestamp BETWEEN %s AND %s
            GROUP BY country
            ORDER BY count DESC
            LIMIT 15
        """, (start_date, end_date))
        
        if not geo_data.empty:
            fig = px.bar(geo_data, x='country', y='count', title='Top Countries by Transaction Volume')
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No geographic data available")
    
    # Metrics Tab
    with tab3:
        st.header("Business Metrics")
        
        # Daily metrics
        st.subheader("Daily Metrics Trends")
        daily_metrics = run_query("""
            SELECT date, total_transactions, total_amount, success_rate
            FROM daily_metrics
            WHERE date BETWEEN %s AND %s
            ORDER BY date
        """, (start_date, end_date))
        
        if not daily_metrics.empty:
            # Create subplots
            fig = go.Figure()
            
            # Add traces
            fig.add_trace(go.Scatter(
                x=daily_metrics['date'], 
                y=daily_metrics['total_transactions'],
                mode='lines+markers',
                name='Transactions'
            ))
            
            fig.add_trace(go.Scatter(
                x=daily_metrics['date'], 
                y=daily_metrics['success_rate'],
                mode='lines+markers',
                name='Success Rate',
                yaxis='y2'
            ))
            
            # Update layout
            fig.update_layout(
                title='Daily Transactions and Success Rate',
                yaxis=dict(title='Transactions'),
                yaxis2=dict(title='Success Rate (%)', overlaying='y', side='right')
            )
            
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No daily metrics data available")
        
        # Fraud detection
        st.subheader("Fraud Detection")
        fraud_data = run_query("""
            SELECT DATE(detected_at) as date, COUNT(*) as fraud_cases
            FROM fraud_signals
            WHERE detected_at BETWEEN %s AND %s
            GROUP BY DATE(detected_at)
            ORDER BY date
        """, (start_date, end_date))
        
        if not fraud_data.empty:
            fig = px.bar(fraud_data, x='date', y='fraud_cases', title='Fraud Cases Over Time')
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No fraud data available")
    
    # System Tab
    with tab4:
        st.header("System Monitoring")
        
        # Database stats
        st.subheader("Database Statistics")
        
        # Table sizes
        table_sizes = run_query("""
            SELECT 
                table_name,
                pg_size_pretty(pg_total_relation_size(quote_ident(table_name))) as size
            FROM information_schema.tables 
            WHERE table_schema = 'public'
            ORDER BY pg_total_relation_size(quote_ident(table_name)) DESC
        """)
        
        if not table_sizes.empty:
            st.dataframe(table_sizes, use_container_width=True)
        else:
            st.info("No table size information available")
        
        # Recent audit logs
        st.subheader("Recent Audit Logs")
        audit_logs = run_query("""
            SELECT job_name, status, rows_processed, started_at, finished_at
            FROM audit_log
            ORDER BY started_at DESC
            LIMIT 10
        """)
        
        if not audit_logs.empty:
            st.dataframe(audit_logs, use_container_width=True)
        else:
            st.info("No audit logs available")
        
        # System info
        st.subheader("System Information")
        st.info("Dashboard connected to PostgreSQL database")
        st.info(f"Database host: {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        st.info(f"Database name: {DB_CONFIG['database']}")

# Run the app
if __name__ == "__main__":
    main()