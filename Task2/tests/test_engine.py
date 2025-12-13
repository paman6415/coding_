import io
import pytest
import pandas as pd
from analytics_core.data_loader import compute_derived_columns
from analytics_core.data_processor import DataProcessor

SAMPLE = """date,product,category,quantity,unit_price,region
2025-01-01,Widget A,Widgets,2,10,APAC
2025-01-02,Widget B,Widgets,1,20,EU
2025-02-01,Widget A,Widgets,3,10,APAC
"""

LARGE_SAMPLE = """transaction_id,date,customer_id,gender,age,category,quantity,price,amount
T001,2025-01-01,C001,Male,25,Electronics,2,500,1000
T002,2025-01-02,C002,Female,30,Clothing,3,50,150
T003,2025-01-03,C003,Male,35,Electronics,1,800,800
T004,2025-01-04,C001,Male,25,Clothing,2,60,120
T005,2025-01-05,C004,Female,40,Beauty,5,20,100
T006,2025-01-06,C002,Female,30,Electronics,1,600,600
T007,2025-01-07,C005,Male,28,Beauty,3,30,90
T008,2025-01-08,C003,Male,35,Clothing,4,40,160
T009,2025-01-09,C006,Female,32,Electronics,2,700,1400
T010,2025-01-10,C004,Female,40,Clothing,1,80,80
"""

SALES_SAMPLE = """date,region,product,quantity,price,salesperson
2025-01-15,North,Laptop,2,1000,Alice
2025-01-16,South,Phone,5,500,Bob
2025-01-17,North,Tablet,3,300,Alice
2025-01-18,East,Laptop,1,1000,Charlie
2025-01-19,South,Phone,2,500,Bob
2025-01-20,West,Tablet,4,300,Diana
2025-01-21,North,Laptop,3,1000,Alice
2025-01-22,South,Phone,1,500,Bob
"""


class TestGroupByOperations:
    
    def test_groupby_single_column_single_metric(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {"amount": "float(quantity) * float(unit_price)"})
        
        engine = DataProcessor()
        op = {
            "name": "category_totals",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]}
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 1
        assert result[0]["category"] == "Widgets"
        assert result[0]["amount_sum"] == 70.0
    
    def test_groupby_multi_column(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {"amount": "float(quantity) * float(unit_price)"})
        
        engine = DataProcessor()
        op = {
            "name": "region_product_stats",
            "type": "groupby",
            "group_by": ["region", "product"],
            "metrics": {"amount": ["sum", "count"]}
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 2
        apac_widget_a = [r for r in result if r["region"] == "APAC" and r["product"] == "Widget A"]
        assert len(apac_widget_a) == 1
        assert apac_widget_a[0]["amount_sum"] == 50.0
        assert apac_widget_a[0]["amount_count"] == 2
    
    def test_groupby_multi_metric(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {"amount": "float(quantity) * float(unit_price)"})
        
        engine = DataProcessor()
        op = {
            "name": "prod_stats",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {
                "amount": ["sum", "avg"],
                "quantity": ["sum", "avg"]
            },
            "filter": "region != 'EU'",
            "sort": {"by": "amount_sum", "order": "desc"},
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 1
        row = result[0]
        assert row["product"] == "Widget A"
        assert row["amount_sum"] == 50.0
        assert row["amount_avg"] == 25.0
        assert row["quantity_sum"] == 5.0
        assert row["quantity_avg"] == 2.5
    
    def test_groupby_with_sorting_asc(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "category_sales",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]},
            "sort": {"by": "amount_sum", "order": "asc"}
        }
        
        result = engine.run_operation(df, op)
        assert len(result) >= 2
        assert result[0]["amount_sum"] <= result[1]["amount_sum"]
    
    def test_groupby_with_sorting_desc(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "category_sales",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]},
            "sort": {"by": "amount_sum", "order": "desc"}
        }
        
        result = engine.run_operation(df, op)
        assert len(result) >= 2
        assert result[0]["amount_sum"] >= result[1]["amount_sum"]
    
    def test_groupby_with_limit(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "top_categories",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]},
            "sort": {"by": "amount_sum", "order": "desc"},
            "limit": 2
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 2
    
    def test_groupby_with_filter(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "male_category_spending",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]},
            "filter": "gender == 'Male'"
        }
        
        result = engine.run_operation(df, op)
        total = sum(r["amount_sum"] for r in result)
        assert total == 2170.0


class TestAggregationOperations:
    
    def test_aggregation_all_metrics(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {"amount": "float(quantity) * float(unit_price)"})
        
        engine = DataProcessor()
        op = {
            "name": "totals",
            "type": "aggregation",
            "metrics": {
                "amount": ["sum", "count", "avg", "min", "max"],
            }
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_sum"] == 70.0
        assert result["amount_count"] == 3
        assert abs(result["amount_avg"] - (70 / 3)) < 0.001
        assert result["amount_min"] == 20.0
        assert result["amount_max"] == 30.0
    
    def test_aggregation_multiple_columns(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "overall_stats",
            "type": "aggregation",
            "metrics": {
                "amount": ["sum", "avg"],
                "quantity": ["sum", "avg"],
                "age": ["avg", "min", "max"]
            }
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_sum"] == 4500.0
        assert result["quantity_sum"] == 24.0
        assert result["age_min"] == 25.0
        assert result["age_max"] == 40.0
    
    def test_aggregation_with_filter(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "high_value_stats",
            "type": "aggregation",
            "metrics": {"amount": ["sum", "count"]},
            "filter": "amount > 500"
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_count"] == 4
        assert result["amount_sum"] == 3800.0
    
    def test_aggregation_count_only(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "row_count",
            "type": "aggregation",
            "metrics": {"amount": ["count"]}
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_count"] == 10


class TestDerivedFields:
    
    def test_derived_fields_basic(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {
            "amount": "float(quantity) * float(unit_price)",
            "year_month": "date[:7]"
        })
        
        assert len(df) == 3
        assert df.iloc[0]["amount"] == 20.0
        assert df.iloc[0]["year_month"] == "2025-01"
        assert df.iloc[2]["year_month"] == "2025-02"
    
    def test_derived_fields_multiple(self):
        df = pd.read_csv(io.StringIO(SALES_SAMPLE))
        df = compute_derived_columns(df, {
            "revenue": "int(quantity) * int(price)",
            "month": "date[5:7]",
            "year": "date[:4]"
        })
        
        assert "revenue" in df.columns
        assert "month" in df.columns
        assert "year" in df.columns
        assert df.iloc[0]["revenue"] == 2000
        assert df.iloc[0]["month"] == "01"
        assert df.iloc[0]["year"] == "2025"
    
    def test_derived_fields_string_operations(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        df = compute_derived_columns(df, {
            "customer_prefix": "customer_id[:4]"
        })
        
        assert "customer_prefix" in df.columns
        assert df.iloc[0]["customer_prefix"] == "C001"
        assert df.iloc[1]["customer_prefix"] == "C002"


class TestFilterOperations:
    
    def test_filter_simple_equality(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "electronics_only",
            "type": "aggregation",
            "metrics": {"amount": ["sum"]},
            "filter": "category == 'Electronics'"
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_sum"] == 3800.0
    
    def test_filter_numeric_comparison(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "high_quantity",
            "type": "aggregation",
            "metrics": {"quantity": ["sum"]},
            "filter": "quantity >= 3"
        }
        
        result = engine.run_operation(df, op)
        assert result["quantity_sum"] == 15.0
    
    def test_filter_complex_and(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "male_electronics",
            "type": "aggregation",
            "metrics": {"amount": ["count"]},
            "filter": "gender == 'Male' and category == 'Electronics'"
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_count"] == 2
    
    def test_filter_complex_or(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        df = compute_derived_columns(df, {"amount": "float(quantity) * float(unit_price)"})
        
        engine = DataProcessor()
        op = {
            "name": "filtered",
            "type": "aggregation",
            "metrics": {"amount": ["count"]},
            "filter": "(amount > 25 and region == 'APAC') or region == 'EU'"
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_count"] == 2
    
    def test_filter_with_groupby(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "female_by_category",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["sum"]},
            "filter": "gender == 'Female'"
        }
        
        result = engine.run_operation(df, op)
        total = sum(r["amount_sum"] for r in result)
        assert total == 2330.0


class TestSortingAndLimits:
    
    def test_sort_ascending(self):
        df = pd.read_csv(io.StringIO(SALES_SAMPLE))
        df = compute_derived_columns(df, {"revenue": "int(quantity) * int(price)"})
        
        engine = DataProcessor()
        op = {
            "name": "products_asc",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {"revenue": ["sum"]},
            "sort": {"by": "revenue_sum", "order": "asc"}
        }
        
        result = engine.run_operation(df, op)
        assert result[0]["revenue_sum"] <= result[-1]["revenue_sum"]
    
    def test_sort_descending(self):
        df = pd.read_csv(io.StringIO(SALES_SAMPLE))
        df = compute_derived_columns(df, {"revenue": "int(quantity) * int(price)"})
        
        engine = DataProcessor()
        op = {
            "name": "products_desc",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {"revenue": ["sum"]},
            "sort": {"by": "revenue_sum", "order": "desc"}
        }
        
        result = engine.run_operation(df, op)
        assert result[0]["revenue_sum"] >= result[-1]["revenue_sum"]
    
    def test_limit_results(self):
        df = pd.read_csv(io.StringIO(SALES_SAMPLE))
        df = compute_derived_columns(df, {"revenue": "int(quantity) * int(price)"})
        
        engine = DataProcessor()
        op = {
            "name": "top_2_products",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {"revenue": ["sum"]},
            "sort": {"by": "revenue_sum", "order": "desc"},
            "limit": 2
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 2
    
    def test_top_per_group(self):
        csv_data = """date,product,amount
2025-01,A,100
2025-01,B,200
2025-01,C,50
2025-02,A,150
2025-02,B,75
2025-02,C,300
"""
        
        df = pd.read_csv(io.StringIO(csv_data))
        
        engine = DataProcessor()
        op = {
            "name": "top_products",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {"amount": ["sum"]},
            "sort": {"by": "amount_sum", "order": "desc"},
            "post": {
                "top_per": "date",
                "by": "amount",
                "top": 2
            }
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 3


class TestEdgeCases:
    
    def test_empty_dataframe(self):
        df = pd.DataFrame(columns=["col1", "col2"])
        
        engine = DataProcessor()
        op = {
            "name": "empty_test",
            "type": "aggregation",
            "metrics": {"col1": ["count"]}
        }
        
        result = engine.run_operation(df, op)
        assert result["col1_count"] == 0
    
    def test_single_row(self):
        csv_data = "product,amount\nWidget,100\n"
        df = pd.read_csv(io.StringIO(csv_data))
        
        engine = DataProcessor()
        op = {
            "name": "single_row",
            "type": "aggregation",
            "metrics": {"amount": ["sum", "avg", "min", "max"]}
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_sum"] == 100
        assert result["amount_avg"] == 100
        assert result["amount_min"] == 100
        assert result["amount_max"] == 100
    
    def test_filter_matches_nothing(self):
        df = pd.read_csv(io.StringIO(SAMPLE))
        
        engine = DataProcessor()
        op = {
            "name": "no_matches",
            "type": "aggregation",
            "metrics": {"quantity": ["count"]},
            "filter": "quantity > 1000"
        }
        
        result = engine.run_operation(df, op)
        assert result["quantity_count"] == 0
    
    def test_all_same_values(self):
        csv_data = """product,amount
A,100
A,100
A,100
"""
        df = pd.read_csv(io.StringIO(csv_data))
        
        engine = DataProcessor()
        op = {
            "name": "same_values",
            "type": "groupby",
            "group_by": ["product"],
            "metrics": {"amount": ["sum", "avg", "min", "max"]}
        }
        
        result = engine.run_operation(df, op)
        assert len(result) == 1
        assert result[0]["amount_sum"] == 300
        assert result[0]["amount_avg"] == 100
        assert result[0]["amount_min"] == 100
        assert result[0]["amount_max"] == 100


class TestComplexScenarios:
    
    def test_multi_stage_analysis(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        engine = DataProcessor()
        
        op1 = {
            "name": "gender_totals",
            "type": "groupby",
            "group_by": ["gender"],
            "metrics": {"amount": ["sum", "count"]}
        }
        result1 = engine.run_operation(df, op1)
        assert len(result1) == 2
        
        op2 = {
            "name": "category_totals",
            "type": "groupby",
            "group_by": ["category"],
            "metrics": {"amount": ["avg"]}
        }
        result2 = engine.run_operation(df, op2)
        assert len(result2) == 3
    
    def test_derived_then_filter(self):
        df = pd.read_csv(io.StringIO(LARGE_SAMPLE))
        df = compute_derived_columns(df, {
            "high_value": "int(amount) > 500"
        })
        
        engine = DataProcessor()
        op = {
            "name": "high_value_electronics",
            "type": "aggregation",
            "metrics": {"amount": ["sum"]},
            "filter": "high_value == True and category == 'Electronics'"
        }
        
        result = engine.run_operation(df, op)
        assert result["amount_sum"] == 3800.0
    
    def test_complex_groupby_with_all_features(self):
        df = pd.read_csv(io.StringIO(SALES_SAMPLE))
        df = compute_derived_columns(df, {"revenue": "int(quantity) * int(price)"})
        
        engine = DataProcessor()
        op = {
            "name": "region_performance",
            "type": "groupby",
            "group_by": ["region"],
            "metrics": {
                "revenue": ["sum", "avg", "count"],
                "quantity": ["sum"]
            },
            "filter": "quantity > 1",
            "sort": {"by": "revenue_sum", "order": "desc"},
            "limit": 3
        }
        
        result = engine.run_operation(df, op)
        assert len(result) <= 3
        assert "revenue_sum" in result[0]
        assert "revenue_avg" in result[0]
        assert "quantity_sum" in result[0]
