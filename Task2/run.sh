#!/bin/bash
# run.sh - Execute CSV Analytics Processing System

set -e  # Exit on error

echo "=================================================="
echo "CSV Analytics Processing System - Running Analysis"
echo "=================================================="
echo ""

# Default config file
CONFIG_FILE="${1:-config.json}"

# Check if config exists
if [ ! -f "$CONFIG_FILE" ]; then
    echo "❌ Error: Configuration file '$CONFIG_FILE' not found"
    echo "Usage: ./run.sh [config_file.json]"
    echo "Example: ./run.sh custom_analysis.json"
    exit 1
fi

# Check if pandas is installed
if ! python3 -c "import pandas" 2>/dev/null; then
    echo "❌ Error: pandas is not installed"
    echo "Please run: ./setup.sh"
    exit 1
fi

# Run the analysis
echo "✓ Using config: $CONFIG_FILE"
echo "✓ Starting analysis..."
echo ""
python3 run_local.py --config "$CONFIG_FILE"

echo ""
echo "=================================================="
echo "✅ Analysis complete!"
echo "=================================================="
