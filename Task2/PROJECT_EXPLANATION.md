# 📊 CSV Analytics Engine - Detailed Explanation

## 🎯 What is This Project?

This is a **CSV Analytics Engine** - a tool that helps you analyze CSV files (like Excel spreadsheets) without writing complex code. Instead of writing Python scripts, you just write a simple JSON configuration file that tells the system:

- What data to load
- How to clean and validate it
- What calculations to perform
- How to display the results

**Think of it like a recipe book for data analysis!** You write the recipe (JSON config), and the engine does all the cooking (data processing).

---

## 🏗️ How It Works - The Big Picture

Here's the flow of how data moves through the system:

```
CSV File → Load Data → Validate & Clean → Add Derived Fields → Run Operations → Display Results
```

Let me break this down with a real example:

### Example Scenario: Analyzing Sales Transactions

Imagine you have a CSV file with sales transactions:
- Transaction ID
- Date
- Product Category
- Total Amount
- Quantity
- Customer Gender
- Customer Age

You want to answer questions like:
- "What's the total sales per category?"
- "Which gender spends more on average?"
- "What are the monthly sales trends?"

Instead of writing 100+ lines of Python code, you write a simple JSON config!

---

## 📁 Project Structure - What Each File Does

### 1. **`engine.py`** - The Main Orchestrator
**What it does:** This is the "brain" that coordinates everything. However, I notice this file seems to be a duplicate of `data_processor.py`. The actual engine logic is in `data_processor.py`.

### 2. **`data_processor.py`** - The Calculator
**What it does:** This is where all the math happens!

**Key Functions:**
- **`run_operation()`**: Takes your data and an operation (like "calculate total sales"), and returns results
- **`_run_aggregation()`**: Calculates overall statistics (like total, average, min, max across ALL data)
- **`_run_groupby()`**: Groups data by categories and calculates metrics for each group
- **`_apply_filter()`**: Filters rows based on conditions (like "only show transactions > $100")

**Example:**
```python
# If you want to calculate total sales across all transactions:
operation = {
    "type": "aggregation",
    "metrics": {
        "Total Amount": ["sum"]  # Sum all amounts
    }
}
# Result: {"Total Amount_sum": 50000.00}
```

### 3. **`expression_evaluator.py`** - The Safe Expression Parser
**What it does:** Safely evaluates expressions like `"Total Amount > 100"` or `"Date[5:7]"` (to extract month from date).

**Why it's important:** Instead of using dangerous `eval()`, it uses Python's AST (Abstract Syntax Tree) to safely parse and execute expressions. This prevents security vulnerabilities.

**Example:**
```python
# You can write filters like:
filter = "Total Amount > 100 and Quantity > 5"
# This safely checks: Is amount > 100 AND quantity > 5?
```

### 4. **`data_validator.py`** - The Quality Checker
**What it does:** Checks your data for problems and fixes them automatically.

**What it checks:**
- **Missing values (nulls)**: Are there empty cells?
- **Duplicates**: Are there duplicate rows?
- **Outliers**: Are there weird values that don't make sense?
- **Required columns**: Are all necessary columns present?

**Example:**
```python
# If a column has 95% missing values, it gets dropped
# If there are duplicate rows, they get removed
# If you specify required columns, it checks they exist
```

### 5. **`data_loader.py`** - The File Reader
**What it does:** Loads CSV files into memory (as pandas DataFrames).

**Smart Features:**
- **Chunking**: For huge files (>500MB), it loads them in chunks to save memory
- **Derived Fields**: Can create new columns from existing ones using expressions

**Example:**
```python
# If your date is "2024-03-15", you can extract:
derived_fields = {
    "month": "Date[5:7]",  # Gets "03"
    "year": "Date[:4]"     # Gets "2024"
}
```

### 6. **`chunk_processor.py`** - The Memory Saver
**What it does:** Processes very large files in chunks to avoid running out of memory.

**How it works:**
- Reads file in chunks of 100,000 rows
- Processes each chunk separately
- Combines results at the end

**Example:**
```python
# For a 1GB file with 10 million rows:
# Instead of loading all at once (might crash!), it:
# 1. Loads chunk 1 (rows 1-100,000) → processes → saves results
# 2. Loads chunk 2 (rows 100,001-200,000) → processes → combines with chunk 1
# 3. Continues until done
```

### 7. **`config_loader.py`** - The Config Reader
**What it does:** Simply reads your JSON configuration file.

### 8. **`io_utils.py`** - Helper Functions
**What it does:** Utility functions for loading data and computing derived columns.

---

## 🔄 Complete Example Walkthrough

Let's trace through a complete example using the provided config file:

### Step 1: Configuration File (`transactions_analysis_config.json`)

```json
{
  "input_csv": "sample_data/transactions_data.csv",
  
  "data_quality": {
    "enabled": true,
    "remove_duplicates": true,
    "null_threshold": 90
  },
  
  "derived_fields": {
    "month": "Date[5:7]",
    "year": "Date[:4]"
  },
  
  "operations": [
    {
      "name": "category_performance",
      "type": "groupby",
      "group_by": ["Product Category"],
      "metrics": {
        "Total Amount": ["sum", "avg", "count"]
      }
    }
  ]
}
```

### Step 2: What Happens When You Run It

#### A. **Load Data** (`data_loader.py`)
```python
# Reads: sample_data/transactions_data.csv
# Result: DataFrame with columns like:
#   Transaction ID | Date | Product Category | Total Amount | Quantity | ...
```

#### B. **Validate Data** (`data_validator.py`)
```python
# Checks:
# - Are there duplicates? → Remove them
# - Are there too many nulls? → Drop columns with >90% nulls
# - Are required columns present? → Check "Transaction ID" and "Total Amount"
# Result: Clean DataFrame ready for analysis
```

#### C. **Add Derived Fields** (`data_loader.py` + `expression_evaluator.py`)
```python
# For each row:
#   Date = "2024-03-15"
#   month = Date[5:7] = "03"  (extracts characters 5-7)
#   year = Date[:4] = "2024"  (extracts first 4 characters)
# Result: DataFrame now has "month" and "year" columns
```

#### D. **Run Operations** (`data_processor.py`)
```python
# Operation: "category_performance"
# Type: groupby
# Group by: Product Category
# Metrics: Total Amount (sum, avg, count)

# What happens:
# 1. Groups all rows by "Product Category"
#    - Electronics: rows 1, 5, 12, ...
#    - Clothing: rows 2, 8, 15, ...
#    - Food: rows 3, 9, 20, ...
#
# 2. For each group, calculates:
#    - Electronics: 
#      * Total Amount_sum = 5000 + 3000 + 2000 = 10000
#      * Total Amount_avg = 10000 / 3 = 3333.33
#      * Total Amount_count = 3
#    - Clothing: (similar calculations)
#    - Food: (similar calculations)
#
# Result: List of dictionaries, one per category
```

#### E. **Display Results** (`run_local.py`)
```python
# Creates a beautiful table showing:
# ┌──────────────────┬──────────────┬──────────────┬─────────────┐
# │ Product Category │ Total Amount │ Total Amount │ Total Amount│
# │                  │     _sum     │     _avg     │   _count    │
# ├──────────────────┼──────────────┼──────────────┼─────────────┤
# │ Electronics      │    10,000.00 │   3,333.33   │      3      │
# │ Clothing         │     8,500.00 │   2,833.33   │      3      │
# └──────────────────┴──────────────┴──────────────┴─────────────┘
```

---

## 🎨 Operation Types Explained

### Type 1: **Aggregation** - Overall Statistics

**What it does:** Calculates metrics across ALL your data (no grouping).

**Example:**
```json
{
  "name": "overall_statistics",
  "type": "aggregation",
  "metrics": {
    "Total Amount": ["sum", "avg", "min", "max"],
    "Quantity": ["sum", "avg"]
  }
}
```

**What you get:**
```python
{
  "Total Amount_sum": 50000.00,    # Total of all amounts
  "Total Amount_avg": 125.50,      # Average amount
  "Total Amount_min": 10.00,        # Smallest amount
  "Total Amount_max": 1000.00,      # Largest amount
  "Quantity_sum": 400,              # Total quantity
  "Quantity_avg": 1.0               # Average quantity
}
```

**Real-world use:** "What's our total revenue?" or "What's the average transaction size?"

---

### Type 2: **GroupBy** - Statistics Per Category

**What it does:** Groups data by one or more columns, then calculates metrics for each group.

**Example:**
```json
{
  "name": "category_performance",
  "type": "groupby",
  "group_by": ["Product Category"],
  "metrics": {
    "Total Amount": ["sum", "avg"]
  }
}
```

**What you get:**
```python
[
  {
    "Product Category": "Electronics",
    "Total Amount_sum": 10000.00,
    "Total Amount_avg": 3333.33
  },
  {
    "Product Category": "Clothing",
    "Total Amount_sum": 8500.00,
    "Total Amount_avg": 2833.33
  }
]
```

**Real-world use:** "Which product category generates the most revenue?" or "What's the average sale per category?"

---

### Advanced GroupBy Features

#### A. **Sorting**
```json
{
  "sort": {
    "by": "Total Amount_sum",
    "order": "desc"  // or "asc"
  }
}
```
**What it does:** Sorts results by a column (highest to lowest, or lowest to highest).

#### B. **Limiting**
```json
{
  "limit": 10
}
```
**What it does:** Only shows the top 10 results.

#### C. **Top N Per Group**
```json
{
  "post": {
    "top_per": "Gender",
    "by": "Total Amount_sum",
    "top": 2
  }
}
```
**What it does:** For each Gender, show only the top 2 categories by Total Amount.

**Example:**
```
Instead of:
- Male: Electronics ($5000), Clothing ($3000), Food ($2000), Books ($1000)
- Female: Electronics ($6000), Clothing ($4000), Food ($1500), Books ($800)

You get (top 2 per gender):
- Male: Electronics ($5000), Clothing ($3000)
- Female: Electronics ($6000), Clothing ($4000)
```

#### D. **Filtering**
```json
{
  "filter": "Total Amount > 100 and Quantity > 2"
}
```
**What it does:** Only processes rows that match the condition.

---

## 🔒 Security Feature: Safe Expression Evaluation

### The Problem
Using Python's `eval()` function is dangerous because malicious code could be executed.

### The Solution
`expression_evaluator.py` uses Python's AST (Abstract Syntax Tree) to:
1. Parse the expression safely
2. Only allow whitelisted operations (+, -, *, /, comparisons, etc.)
3. Block dangerous functions

**Allowed:**
- Math: `+`, `-`, `*`, `/`, `%`
- Comparisons: `>`, `<`, `>=`, `<=`, `==`, `!=`
- Logic: `and`, `or`, `not`
- Functions: `int()`, `float()`, `str()`, `len()`
- String slicing: `"Date[5:7]"`

**Blocked:**
- File operations
- Network calls
- System commands
- Import statements

---

## 📊 Data Quality Features

### 1. **Null Handling**
```json
{
  "null_threshold": 90,
  "handle_nulls": "mean"  // or "median", "mode", "zero", "drop"
}
```

**What happens:**
- If a column has >90% nulls → Column is dropped
- If `handle_nulls` is set:
  - `"mean"`: Fill numeric columns with average value
  - `"median"`: Fill with median value
  - `"mode"`: Fill with most common value
  - `"zero"`: Fill with 0
  - `"drop"`: Remove rows with any nulls

### 2. **Duplicate Detection**
```json
{
  "remove_duplicates": true
}
```
**What happens:** Removes duplicate rows (exact copies).

### 3. **Outlier Detection**
```json
{
  "detect_outliers": true,
  "outlier_threshold": 3.0
}
```
**What happens:** Uses Z-score to find values that are 3+ standard deviations from the mean. Reports them as warnings (doesn't remove them automatically).

### 4. **Required Columns**
```json
{
  "required_columns": ["Transaction ID", "Total Amount"]
}
```
**What happens:** If these columns are missing, the process stops with an error.

---

## 🚀 Performance Optimizations

### Chunking for Large Files

**When it activates:**
- File size > 500MB (configurable)

**How it works:**
1. Instead of loading entire file → Load in chunks of 100,000 rows
2. Process each chunk separately
3. Combine results at the end

**Benefits:**
- Uses less memory
- Can process files larger than available RAM
- Shows progress bar (if `tqdm` is installed)

---

## 📝 Complete Real-World Example

Let's say you run the provided config file:

```bash
python run_local.py --config transactions_analysis_config.json
```

### What Happens:

1. **Loads** `sample_data/transactions_data.csv`

2. **Validates:**
   - Checks for duplicates → Removes them
   - Checks for nulls → Drops columns with >90% nulls
   - Verifies required columns exist

3. **Adds Derived Fields:**
   - Creates `month` column from `Date`
   - Creates `year` column from `Date`

4. **Runs 7 Operations:**
   - `category_performance`: Sales by product category
   - `gender_spending_analysis`: Spending by gender and category
   - `age_demographics`: Age stats by gender
   - `monthly_sales_trend`: Sales trends by month/year
   - `top_categories_per_gender`: Top 2 categories per gender
   - `overall_statistics`: Overall summary stats
   - `customer_spending_patterns`: Average spending patterns

5. **Displays Results:**
   - Beautiful formatted tables for each operation
   - Summary statistics
   - Quality report

---

## 🎓 Key Concepts Summary

| Concept | What It Means | Example |
|---------|---------------|---------|
| **Aggregation** | Calculate stats across ALL data | Total revenue, average price |
| **GroupBy** | Calculate stats per category | Revenue per product category |
| **Filter** | Only process matching rows | Only transactions > $100 |
| **Sort** | Order results | Highest to lowest sales |
| **Limit** | Show only top N | Top 10 categories |
| **Derived Field** | New column from existing | Extract month from date |
| **Chunking** | Process large files in pieces | Handle 1GB+ files |
| **Validation** | Check data quality | Find duplicates, nulls, outliers |

---

## 💡 Why This Design?

1. **JSON Configuration**: Non-programmers can use it
2. **Modular Design**: Each component has a single responsibility
3. **Safe**: No dangerous code execution
4. **Scalable**: Handles large files efficiently
5. **Flexible**: Supports complex operations
6. **User-Friendly**: Beautiful output with Rich library

---

## 🔧 How to Extend It

Want to add a new aggregation function?

1. Add to `AGGREGATION_FUNCTION_MAP` in `data_processor.py`:
```python
AGGREGATION_FUNCTION_MAP = {
    "sum": "sum",
    "count": "count",
    "avg": "mean",
    "your_new_function": "pandas_function_name"
}
```

2. Use it in your config:
```json
{
  "metrics": {
    "Total Amount": ["your_new_function"]
  }
}
```

---

## 🎯 Summary

This project is a **declarative data analytics engine**. Instead of writing imperative code ("do this, then that"), you write declarative configs ("I want this result"). The engine figures out how to get there.

**Perfect for:**
- Business analysts who don't code
- Quick data exploration
- Reproducible analyses
- Processing large datasets
- Automated reporting

**Key Strength:** Write once, run many times with different data files!

