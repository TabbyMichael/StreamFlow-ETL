# Senior-Level End-to-End ETL Hybrid Streaming System (Fintech Transactions)

This project demonstrates a complete senior-level operational ETL engineering portfolio showcasing real-time streaming ingestion, batch processing, data warehousing, quality assurance, and monitoring.

## Architecture Overview

```
┌─────────────────┐    ┌──────────────┐    ┌──────────────────┐
│  Transaction    │───▶│              │───▶│   Stream         │
│  Generator      │    │   Redpanda   │    │  Processors      │
│(20-50 events/s) │    │   (Kafka)    │    │(Faust Consumers) │
└─────────────────┘    └──────────────┘    └─────────┬────────┘
                                                     │
                                                     ▼
                                            ┌──────────────────┐
                                            │   Staging DB     │
                                            │   (PostgreSQL)   │
                                            └─────────┬────────┘
                                                      │
                        ┌─────────────────────────────┼─────────────────────────────┐
                        │                             │                             │
                        ▼                             ▼                             ▼
               ┌──────────────────┐      ┌──────────────────────┐      ┌────────────────────┐
               │   Raw Events     │      │  Curated Events      │      │   Fraud Signals    │
               └──────────────────┘      └──────────────────────┘      └────────────────────┘
                        │
                        ▼
               ┌──────────────────┐
               │                  │
               │   Batch ETL      │◀═════════ Prefect Orchestration
               │  (Prefect)       ║
               └─────────┬────────┘
                         │
                         ▼
                ┌──────────────────┐
                │                  │
                │   Data Warehouse │
                │   (PostgreSQL)   │
                └─────────┬────────┘
                          │
                          ▼
                 ┌──────────────────┐
                 │   Daily Metrics  │
                 └──────────────────┘


Monitoring & Observability Stack:
┌─────────────────┐    ┌──────────────┐    ┌──────────────────┐
│   Prometheus    │◀──▶│   Grafana    │◀──▶│   Streamlit      │
│  Metrics Store  │    │  Dashboard   │    │  Dashboard       │
└─────────────────┘    └──────────────┘    └──────────────────┘
```

## System Components

1. **Real-time Streaming Ingestion**
   - Redpanda (Kafka-compatible) for message brokering
   - Synthetic transaction generator producing 20-50 events/second
   - Transaction schema with fields: transaction_id, user_id, timestamp, currencies, exchange_rate, amounts, payment_method, status, country

2. **Stream Processing Layer**
   - Faust stream processors with:
     - Idempotency and de-duplication
     - Schema evolution support (v1 → v2)
     - Dead letter queue (DLQ) handling
     - Logging and metrics collection

3. **Batch ETL Layer**
   - Prefect orchestration for batch workflows:
     - Daily consolidation with aggregations and fraud metrics
     - Hourly reconciliation between streaming and raw stores
     - Late-arriving data handling

4. **Data Warehouse**
   - PostgreSQL with optimized schema design:
     - Raw transactions storage
     - Curated transactions with business logic applied
     - Daily metrics aggregation tables
     - Fraud signals detection tables
     - Slowly-changing dimensions (SCD2)
     - Partitioning and indexing strategies

5. **Data Quality & Lineage**
   - Great Expectations for data validation
   - Automated lineage tracking in JSON format
   - Anomaly detection for streaming data

6. **Monitoring & Visualization**
   - Prometheus for metrics collection
   - Grafana for operational dashboards
   - Streamlit for custom data visualization

## Project Structure

```
fintech-etl-pipeline/
│
├── docker-compose.yml          # Container orchestration
├── README.md                   # This file
│
├── config/                     # Configuration files
│   └── settings.yaml
│
├── streaming/                  # Real-time processing components
│   ├── producers/
│   │   └── transaction_generator.py
│   ├── consumers/
│   │   ├── transaction_consumer.py
│   │   ├── dlq_consumer.py
│   │   └── reconciliation_consumer.py
│   └── schemas/
│       ├── transaction_v1.json
│       └── transaction_v2.json
│
├── batch/                      # Batch processing workflows
│   ├── prefect_flows/
│   │   ├── daily_aggregate.py
│   │   ├── hourly_reconciliation.py
│   │   └── late_data_handler.py
│   └── utils/
│       ├── extract.py
│       ├── transform.py
│       └── load.py
│
├── warehouse/                  # Database schema and models
│   ├── schema/
│   │   └── create_tables.sql
│   ├── models/
│   │   ├── curated_transactions.sql
│   │   ├── daily_metrics.sql
│   │   └── fraud_signals.sql
│   └── migrations/
│       └── 001_init.sql
│
├── data_quality/               # Data validation and quality checks
│   ├── expectations/
│   │   ├── transaction_schema_expectation.py
│   │   └── anomaly_detection.py
│   └── reports/
│       └── validation_report.html
│
├── monitoring/                 # Observability stack configuration
│   ├── prometheus/
│   │   └── prometheus.yml
│   └── grafana/
│       ├── datasources/
│       └── dashboards/
│           └── pipeline_metrics.json
│
└── dashboard/                  # Custom visualization dashboard
    └── app.py
```

## Getting Started

1. **Prerequisites**
   - Docker and Docker Compose
   - Python 3.9+

2. **Virtual Environment Setup** (Recommended)
   The project uses a virtual environment to manage Python dependencies. This isolates the project dependencies from your system Python installation.
   
   Run the startup script to automatically create and set up the virtual environment:
   ```bash
   chmod +x startup.sh
   ./startup.sh
   ```
   
   Or manually create the virtual environment:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

2. **Installation**
   ```bash
   # Clone the repository
   git clone <repository-url>
   cd fintech-etl-pipeline
   
   # Make startup script executable
   chmod +x startup.sh
   
   # Run startup script (creates virtual environment, starts Docker services, and installs dependencies)
   ./startup.sh
   
   # Activate the virtual environment
   source venv/bin/activate
   
   # Alternatively, you can start services manually:
   # Create virtual environment
   # python3 -m venv venv
   # source venv/bin/activate
   # pip install --upgrade pip
   # pip install -r requirements.txt
   # docker-compose up -d
   ```

3. **Running the Pipeline**
   ```bash
   # Make sure virtual environment is activated
   source venv/bin/activate
   
   # Start the transaction generator (in a new terminal)
   python streaming/producers/transaction_generator.py
   
   # Start stream processors (in separate terminals)
   python streaming/consumers/transaction_consumer.py
   python streaming/consumers/dlq_consumer.py
   python streaming/consumers/reconciliation_consumer.py
   
   # Run batch workflows
   python batch/prefect_flows/daily_aggregate.py
   python batch/prefect_flows/hourly_reconciliation.py
   python batch/prefect_flows/late_data_handler.py
   
   # Start the dashboard
   streamlit run dashboard/app.py
   
   # Deactivate virtual environment when done
   deactivate
   ```
   
   Alternatively, you can use the helper script to run components:
   ```bash
   # Run a component in the virtual environment
   ./run_component.sh python streaming/producers/transaction_generator.py
   ```

4. **Accessing Services**
   - Redpanda Console: http://localhost:9644
   - PostgreSQL: localhost:5432 (demo/demo)
   - Prefect UI: http://localhost:4200
   - Grafana: http://localhost:3000 (admin/admin)
   - Streamlit Dashboard: http://localhost:8501
   
   Note: Some services may take a minute to fully start up.

5. **Testing the Setup**
   ```bash
   # Run the test script to verify all components
   python test_setup.py
   ```
   
   This script will check:
   - Python package installations
   - Docker service status
   - Database connectivity
   - Kafka/Redpanda connectivity

## Key Features Implemented

- ✅ **Idempotent Writes**: Ensured through unique constraints and upsert operations
- ✅ **Back-pressure Handling**: Managed through consumer group configurations
- ✅ **Retry Logic**: Built into both streaming and batch components
- ✅ **Schema Registry & Evolution**: JSON Schema validation with version support
- ✅ **Partition Strategies**: Topic partitioning for scalability
- ✅ **Error Handling & Observability**: Comprehensive logging and metrics
- ✅ **Modularity & Production Structure**: Well-organized, scalable architecture

## Senior-Level Engineering Practices

- **Exactly-once Processing**: Transactional writes with offset management
- **Data Lineage**: Automated tracking of data transformations
- **Quality Gates**: Data validation at ingestion and processing stages
- **Operational Metrics**: Throughput, latency, and error rate monitoring
- **Resilient Design**: Graceful degradation and failure recovery mechanisms
- **Scalable Architecture**: Horizontal scaling capabilities built-in# StreamFlow-ETL
