#!/bin/bash

# Script to run tests and proceed only if they pass

echo "Running tests before starting application..."

# Run tests
python run_all_tests.py

# Check exit code
if [ $? -eq 0 ]; then
    echo "All tests passed! Starting application..."
    streamlit run dashboard/app.py --server.port=8501 --server.address=0.0.0.0
else
    echo "Tests failed! Application will not start."
    echo "Please fix the tests before running the application."
    exit 1
fi