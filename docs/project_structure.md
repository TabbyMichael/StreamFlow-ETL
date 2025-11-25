# Project Structure Documentation

This document explains the organization of the Fintech ETL Hybrid Streaming System.

## Directory Structure

```
fintech-etl-pipeline/
│
├── docker-compose.yml          # Container orchestration
├── Makefile                    # Build automation
├── startup.sh                  # Setup script
├── run_tests.sh                # Test runner
├── test_setup.py               # Setup verification
├── requirements.txt            # Python dependencies
├── README.md                   # Project overview and usage
│
├── config/                     # Configuration files
│   └── settings.yaml           # Application settings
│
├── streaming/                  # Real-time processing components
│   ├── producers/
│   │   └── transaction_generator.py    # Synthetic data generator
│   ├── consumers/
│   │   ├── transaction_consumer.py     # Main stream processor
│   │   ├── dlq_consumer.py             # Dead letter queue handler
│   │   └── reconciliation_consumer.py  # Data consistency checker
│   └── schemas/
│       ├── transaction_v1.json         # Schema version 1
│       └── transaction_v2.json         # Schema version 2
│
├── batch/                      # Batch processing workflows
│   ├── prefect_flows/
│   │   ├── daily_aggregate.py          # Daily metrics aggregation
│   │   ├── hourly_reconciliation.py    # Data consistency checks
│   │   └── late_data_handler.py        # Late arrival processing
│   └── utils/
│       ├── extract.py                  # Data extraction utilities
│       ├── transform.py                # Data transformation utilities
│       └── load.py                     # Data loading utilities
│
├── warehouse/                  # Database schema and models
│   ├── schema/
│   │   └── create_tables.sql           # Database schema definition
│   ├── models/
│   │   ├── curated_transactions.sql     # Business logic views
│   │   ├── daily_metrics.sql           # Aggregated metrics
│   │   └── fraud_signals.sql           # Fraud detection models
│   └── migrations/
│       └── 001_init.sql                # Schema migrations
│
├── data_quality/               # Data validation and quality checks
│   ├── expectations/
│   │   ├── transaction_schema_expectation.py  # Schema validation
│   │   └── anomaly_detection.py               # Statistical anomaly detection
│   └── reports/
│       └── validation_report.html             # Quality reports
│
├── monitoring/                 # Observability stack configuration
│   ├── prometheus/
│   │   └── prometheus.yml              # Metrics collection config
│   └── grafana/
│       ├── datasources/
│       │   └── prometheus.yml          # Grafana datasource config
│       └── dashboards/
│           └── pipeline_metrics.json    # Dashboard definitions
│
├── dashboard/                  # Custom visualization dashboard
│   └── app.py                          # Streamlit dashboard
│
├── docs/                       # Documentation and diagrams
│   ├── architecture-diagram.txt        # ASCII architecture diagram
│   ├── lineage.json                    # Data lineage tracking
│   └── project_structure.md            # This document
│
└── tests/                      # Unit and integration tests
    ├── test_transaction_generator.py   # Generator tests
    ├── test_transaction_consumer.py    # Consumer tests
    └── test_data_quality.py            # Data quality tests
```

## Component Descriptions

### Streaming Layer
- **Producers**: Generate synthetic fintech transaction data
- **Consumers**: Process streaming data with idempotency and error handling
- **Schemas**: JSON Schema definitions for data validation

### Batch Layer
- **Prefect Flows**: Orchestrate batch processing workflows
- **Utils**: Common data processing utilities

### Data Warehouse
- **Schema**: Database table definitions with optimization strategies
- **Models**: Business logic implementations
- **Migrations**: Schema evolution scripts

### Data Quality
- **Expectations**: Data validation rules and anomaly detection
- **Reports**: Quality assessment outputs

### Monitoring
- **Prometheus**: Metrics collection configuration
- **Grafana**: Dashboard definitions and visualizations

### Dashboard
- **Streamlit App**: Custom visualization interface

## Key Design Patterns

1. **Idempotency**: Ensured through unique constraints and upsert operations
2. **Schema Evolution**: Supported through versioned JSON schemas
3. **Error Handling**: Dead letter queue pattern for failed messages
4. **Observability**: Comprehensive metrics and logging
5. **Modularity**: Well-separated components with clear interfaces
6. **Scalability**: Designed for horizontal scaling

## Data Flow

1. **Generation**: [Generator] → Kafka/Redpanda
2. **Streaming**: Kafka/Redpanda → [Consumers] → PostgreSQL (Staging)
3. **Batch**: PostgreSQL (Staging) → [Prefect Flows] → PostgreSQL (Warehouse)
4. **Visualization**: PostgreSQL (Warehouse) → [Dashboards]
5. **Monitoring**: All components → [Prometheus] → [Grafana]

## Testing Strategy

- **Unit Tests**: Component-level validation
- **Integration Tests**: Cross-component verification
- **Setup Tests**: Environment validation
- **Data Quality Tests**: Schema and anomaly validation

This structure supports a production-ready, maintainable, and scalable ETL pipeline suitable for fintech applications.