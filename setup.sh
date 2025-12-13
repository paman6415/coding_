#!/bin/bash
# setup.sh - One-command setup for CSV Analytics Engine

set -e  # Exit on error

echo "=================================================="
echo "CSV Analytics Engine - Setup"
echo "=================================================="
echo ""

# Check Python version
echo "✓ Checking Python installation..."
if ! command -v python3 &> /dev/null; then
    echo "❌ Error: Python 3 is not installed"
    echo "Please install Python 3.8 or higher"
    exit 1
fi

PYTHON_VERSION=$(python3 -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
echo "  Found Python $PYTHON_VERSION"

# Check if pip is available
echo ""
echo "✓ Checking pip..."
if ! python3 -m pip --version &> /dev/null; then
    echo "❌ Error: pip is not installed"
    exit 1
fi

# Install pandas
echo ""
echo "✓ Installing pandas..."
python3 -m pip install --user pandas

# Install pytest for development
echo ""
echo "✓ Installing pytest (for testing)..."
python3 -m pip install --user pytest

# Install package in development mode
echo ""
echo "✓ Installing flex-csv-analytics package..."
python3 -m pip install --user -e .

# Run tests to verify installation
echo ""
echo "✓ Running tests to verify installation..."
python3 -m pytest tests/test_engine.py -v

echo ""
echo "=================================================="
echo "✅ Setup complete!"
echo "=================================================="
echo ""
echo "Next steps:"
echo "  1. Edit analysis_config.json to customize your analysis"
echo "  2. Run: ./run.sh"
echo ""
