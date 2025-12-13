# CSV Analytics Engine

A production-ready analytics engine for processing CSV data with JSON-based configuration. Built on Pandas for high-performance data analysis.

## Features

- JSON-driven configuration
- Multi-metric aggregations (sum, avg, min, max, count)
- Group-by operations with sorting and filtering
- Derived field computation
- Data quality validation
- Secure expression evaluation
- Professional table output

## Installation

```bash
pip install pandas rich pytest
```

## Quick Start

```bash
python3 run_local.py --config transactions_analysis_config.json
```

## Sample Output

```
Dataset: 1,000 rows × 11 columns
Operations: 7 completed
Memory: 408.75 KB
Status: PASSED
```

## Configuration

Define analysis operations in JSON format:

```json
{
  "input_csv": "sample_data/transactions_data.csv",
  "data_quality": {
    "enabled": true,
    "remove_duplicates": true,
    "handle_nulls": "ignore"
  },
  "derived_fields": {
    "month": "Date[5:7]"
  },
  "operations": [
    {
      "name": "category_performance",
      "type": "groupby",
      "group_by": ["Product Category"],
      "metrics": {
        "Total Amount": ["sum", "avg", "count"]
      },
      "sort": {"by": "Total Amount_sum", "order": "desc"}
    }
  ]
}
```

## Operation Types

**Aggregation**: Compute metrics across entire dataset

**GroupBy**: Group data and compute metrics per group

**Filtering**: Apply conditions to subset data

**Sorting**: Order results by any metric

**Limiting**: Restrict output to top N results

## Project Structure

```text
csv-analyzed/
├── src/analytics_core/       # Core analytics modules
├── tests/                    # Test suite (30 tests)
├── sample_data/              # Sample datasets
├── run_local.py              # Main entry point
└── transactions_analysis_config.json
```

## Testing

```bash
python3 -m pytest tests/test_engine.py -v
```

**Test Coverage**: 30 comprehensive tests covering groupby, aggregation, filtering, sorting, and edge cases.

## Advanced Features

### Data Quality Validation

- Duplicate detection and removal
- Null value handling
- Outlier detection
- Required column validation

### Performance Optimization

- Automatic chunking for large files
- Memory-efficient processing
- Configurable chunk size

### Derived Fields

- Safe expression evaluation
- String slicing and manipulation
- Arithmetic operations
- Boolean expressions

## Security

- No `eval()` or `exec()` calls
- Whitelisted AST nodes only
- Sandboxed expression evaluation
- Safe for untrusted configurations

## Dependencies

```text
pandas>=2.0.0
rich>=13.0.0
pytest>=7.0.0
```

## License

MIT License
