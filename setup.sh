#!/bin/bash

# E-Commerce Analytics Setup Script

set -e

echo "========================================"
echo "E-Commerce Analytics - Setup"
echo "========================================"
echo ""

# Check Python version
echo "Checking Python version..."
python3 --version

# Create virtual environment
if [ ! -d "venv" ]; then
    echo ""
    echo "Creating virtual environment..."
    python3 -m venv venv
fi

# Activate virtual environment
echo ""
echo "Activating virtual environment..."
source venv/bin/activate

# Upgrade pip
echo ""
echo "Upgrading pip..."
pip install --upgrade pip

# Install dependencies
echo ""
echo "Installing dependencies..."
pip install -r requirements.txt

echo ""
echo "========================================"
echo "Setup Complete!"
echo "========================================"
echo ""
echo "Next steps:"
echo "1. Activate the virtual environment: source venv/bin/activate"
echo "2. Start the producer: python -m producer.producer"
echo "3. Start the consumer: python -m consumer.consumer"
echo "4. Start the API: uvicorn api.main:app --host 0.0.0.0 --port 8002"
echo ""
