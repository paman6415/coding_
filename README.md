# Intuit Build Challenge

This repository contains two separate projects completed as part of the Intuit Build Challenge.

## Projects

### Task 1: Producer-Consumer Pattern
Enhanced producer-consumer implementation using Python threads with bounded buffer synchronization.

**Location:** `task1/`

**Key Features:**
- Multiple producers & consumers
- Priority queue support
- Rate limiting
- Error handling with dead letter queue
- Statistics & metrics tracking

**Quick Start:**
```bash
cd task1
python -m producer_consumer.runner
```

See [task1/README.md](task1/README.md) for detailed documentation.

### Task 2: CSV Analytics Engine
Production-ready analytics engine for CSV data with JSON-based configuration, powered by pandas.

**Location:** `task2/`

**Key Features:**
- JSON-driven configuration
- Multi-metric aggregations (sum, avg, min, max, count, median, std)
- Group-by operations with sorting and filtering
- Derived field computation
- Data quality validation
- Secure expression evaluation

**Quick Start:**
```bash
cd task2
pip install pandas rich pytest
python3 run_local.py --config transactions_analysis_config.json
```

See [task2/README.md](task2/README.md) for detailed documentation.

## Repository Structure

```
.
├── task1/                    # Producer-Consumer Pattern
│   ├── producer_consumer/    # Main source code
│   ├── tests/                # Test suite
│   └── README.md             # Task 1 documentation
│
├── task2/                    # CSV Analytics Engine
│   ├── src/analytics_core/   # Main source code
│   ├── tests/                # Test suite
│   ├── sample_data/          # Sample CSV files
│   ├── run_local.py          # Main runner
│   └── README.md             # Task 2 documentation
│
└── README.md                 # This file
```

## Getting Started

Each task is independent and can be run separately. Navigate to the respective task directory and follow the instructions in that task's README.

## Author

*paman6415*

All code in this repository is authored by paman6415 as part of the Intuit Build Challenge.
