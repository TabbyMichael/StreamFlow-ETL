#!/bin/bash

# Test runner script for Fintech ETL Pipeline

echo "🧪 Running Fintech ETL Pipeline Tests"
echo "====================================="

# Check if Python is installed
if ! command -v python3 &> /dev/null
then
    echo "❌ Python 3 is not installed"
    exit 1
fi

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "⚠️  Virtual environment not found. Creating one..."
    python3 -m venv venv
fi

# Activate virtual environment
source venv/bin/activate

# Install dependencies
echo "📦 Installing dependencies..."
pip install --upgrade pip >/dev/null 2>&1
pip install -r requirements.txt >/dev/null 2>&1

# Run setup test
echo "🔧 Running setup test..."
python test_setup.py
setup_result=$?

if [ $setup_result -ne 0 ]; then
    echo "❌ Setup test failed"
    deactivate
    exit $setup_result
fi

# Run unit tests
echo "🔬 Running unit tests..."
python -m pytest tests/ -v
test_result=$?

if [ $test_result -ne 0 ]; then
    echo "❌ Unit tests failed"
    deactivate
    exit $test_result
fi

deactivate
echo "✅ All tests passed!"
exit 0