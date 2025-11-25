#!/bin/bash

# Script to run a component in the virtual environment

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "❌ Virtual environment not found. Run './startup.sh' first."
    exit 1
fi

# Activate virtual environment
source venv/bin/activate

# Run the provided command
echo "🐍 Running in virtual environment..."
echo "📦 Command: $*"
echo ""

# Execute the command
"$@"

# Deactivate virtual environment
deactivate