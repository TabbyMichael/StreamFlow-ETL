-- Database schema for Fintech ETL Pipeline

-- Raw events landing table with idempotency support
CREATE TABLE IF NOT EXISTS raw_events (
  id SERIAL PRIMARY KEY,
  event_id TEXT NOT NULL,
  source TEXT NOT NULL,
  event_type TEXT,
  schema_version TEXT,
  payload JSONB,
  metadata JSONB,
  received_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  processed BOOLEAN DEFAULT FALSE,
  UNIQUE (event_id, source)
);

-- Curated transactions table with business logic applied
CREATE TABLE IF NOT EXISTS curated_transactions (
  transaction_id TEXT PRIMARY KEY,
  user_id TEXT,
  timestamp TIMESTAMP WITH TIME ZONE,
  currency_from CHAR(3),
  currency_to CHAR(3),
  exchange_rate NUMERIC,
  amount_original NUMERIC,
  amount_converted NUMERIC,
  payment_method TEXT,
  status TEXT,
  country TEXT,
  risk_score NUMERIC,
  device_type TEXT,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Daily metrics aggregation table
CREATE TABLE IF NOT EXISTS daily_metrics (
  id SERIAL PRIMARY KEY,
  date DATE NOT NULL,
  total_transactions INTEGER,
  total_amount NUMERIC,
  success_rate NUMERIC,
  avg_processing_time NUMERIC,
  top_payment_methods JSONB,
  top_countries JSONB,
  fraud_cases INTEGER,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  UNIQUE (date)
);

-- Fraud signals detection table
CREATE TABLE IF NOT EXISTS fraud_signals (
  id SERIAL PRIMARY KEY,
  transaction_id TEXT REFERENCES curated_transactions(transaction_id),
  signal_type TEXT,
  signal_value TEXT,
  risk_score NUMERIC,
  detected_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
  resolved BOOLEAN DEFAULT FALSE,
  resolved_at TIMESTAMP WITH TIME ZONE
);

-- Dead letter queue messages table
CREATE TABLE IF NOT EXISTS dlq_messages (
  id SERIAL PRIMARY KEY,
  original_message JSONB,
  error_reason TEXT,
  timestamp TIMESTAMP WITH TIME ZONE,
  consumer_group TEXT,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Reconciliation discrepancies table
CREATE TABLE IF NOT EXISTS reconciliation_discrepancies (
  id SERIAL PRIMARY KEY,
  transaction_id TEXT,
  discrepancy_type TEXT,
  transaction_data JSONB,
  timestamp TIMESTAMP WITH TIME ZONE,
  resolved BOOLEAN DEFAULT FALSE,
  resolved_at TIMESTAMP WITH TIME ZONE,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Slowly changing dimension table for users
CREATE TABLE IF NOT EXISTS dim_users (
  user_id TEXT,
  first_name TEXT,
  last_name TEXT,
  email TEXT,
  phone TEXT,
  country TEXT,
  risk_level TEXT,
  effective_date TIMESTAMP WITH TIME ZONE,
  expiry_date TIMESTAMP WITH TIME ZONE,
  is_current BOOLEAN,
  version INTEGER,
  PRIMARY KEY (user_id, version)
);

-- Slowly changing dimension table for countries
CREATE TABLE IF NOT EXISTS dim_countries (
  country_code CHAR(2),
  country_name TEXT,
  region TEXT,
  currency_code CHAR(3),
  exchange_rate_base NUMERIC,
  effective_date TIMESTAMP WITH TIME ZONE,
  expiry_date TIMESTAMP WITH TIME ZONE,
  is_current BOOLEAN,
  version INTEGER,
  PRIMARY KEY (country_code, version)
);

-- Audit log table for ETL processes
CREATE TABLE IF NOT EXISTS audit_log (
  id SERIAL PRIMARY KEY,
  run_id TEXT,
  job_name TEXT,
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  status TEXT,
  rows_processed INTEGER,
  details JSONB,
  created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Lineage tracking table
CREATE TABLE IF NOT EXISTS lineage (
  id SERIAL PRIMARY KEY,
  upstream_table TEXT,
  downstream_table TEXT,
  job_name TEXT,
  transformation_logic TEXT,
  updated_at TIMESTAMPTZ DEFAULT NOW(),
  notes TEXT
);

-- Create indexes for performance
CREATE INDEX IF NOT EXISTS idx_raw_events_event_id ON raw_events(event_id);
CREATE INDEX IF NOT EXISTS idx_raw_events_source ON raw_events(source);
CREATE INDEX IF NOT EXISTS idx_raw_events_received_at ON raw_events(received_at);
CREATE INDEX IF NOT EXISTS idx_raw_events_payload_timestamp ON raw_events((payload->>'timestamp'));
CREATE INDEX IF NOT EXISTS idx_curated_transactions_timestamp ON curated_transactions(timestamp);
CREATE INDEX IF NOT EXISTS idx_curated_transactions_user_id ON curated_transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_curated_transactions_status ON curated_transactions(status);
CREATE INDEX IF NOT EXISTS idx_daily_metrics_date ON daily_metrics(date);
CREATE INDEX IF NOT EXISTS idx_fraud_signals_transaction_id ON fraud_signals(transaction_id);
CREATE INDEX IF NOT EXISTS idx_fraud_signals_detected_at ON fraud_signals(detected_at);
CREATE INDEX IF NOT EXISTS idx_dim_users_user_id ON dim_users(user_id);
CREATE INDEX IF NOT EXISTS idx_dim_users_is_current ON dim_users(is_current);
CREATE INDEX IF NOT EXISTS idx_dim_countries_country_code ON dim_countries(country_code);
CREATE INDEX IF NOT EXISTS idx_dim_countries_is_current ON dim_countries(is_current);

-- Partitioning examples (PostgreSQL 10+)
-- Note: Actual partitioning would depend on data volume and query patterns
-- CREATE TABLE raw_events_y2025m01 PARTITION OF raw_events
--   FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');