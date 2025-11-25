#!/bin/bash

# Fintech ETL Pipeline Startup Script

echo "🚀 Starting Fintech ETL Pipeline..."

# Check if Docker is installed
if ! command -v docker &> /dev/null
then
    echo "❌ Docker is not installed. Please install Docker first."
    exit 1
fi

# Check if Docker Compose is installed
if ! command -v docker-compose &> /dev/null
then
    echo "❌ Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Create Python virtual environment
echo "🐍 Creating Python virtual environment..."
python3 -m venv venv

# Activate virtual environment
source venv/bin/activate

# Upgrade pip
echo "⬆️  Upgrading pip..."
pip install --upgrade pip

# Install Python dependencies
echo "📦 Installing Python dependencies..."
pip install -r requirements.txt

# Start Docker services
echo "🐳 Starting Docker services..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to start..."
sleep 30

# Check if services are running
echo "🔍 Checking service status..."
docker-compose ps

# Create database tables (if not already created by init script)
echo "🗄️  Initializing database schema..."
# This should be handled by the Docker init script, but we can run it manually if needed
# psql -h localhost -U demo -d warehouse -f warehouse/schema/create_tables.sql

echo "✅ Fintech ETL Pipeline is ready!"
echo ""
echo "📊 Access services at:"
echo "   Redpanda Console: http://localhost:9644"
echo "   PostgreSQL: localhost:5432 (demo/demo)"
echo "   Prefect UI: http://localhost:4200"
echo "   Grafana: http://localhost:3000 (admin/admin)"
echo "   Streamlit Dashboard: http://localhost:8501"
echo ""
echo "🐍 To activate the virtual environment:"
echo "   source venv/bin/activate"
echo ""
echo "🚀 To start the transaction generator:"
echo "   python streaming/producers/transaction_generator.py"
echo ""
echo "🔄 To start the stream processors:"
echo "   python streaming/consumers/transaction_consumer.py"
echo "   python streaming/consumers/dlq_consumer.py"
echo "   python streaming/consumers/reconciliation_consumer.py"
echo ""
echo "⚙️  To run batch workflows:"
echo "   python batch/prefect_flows/daily_aggregate.py"
echo "   python batch/prefect_flows/hourly_reconciliation.py"
echo "   python batch/prefect_flows/late_data_handler.py"
echo ""
echo "📈 To start the dashboard:"
echo "   streamlit run dashboard/app.py"