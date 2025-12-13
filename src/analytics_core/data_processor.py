from __future__ import annotations
from typing import Dict, Any, List, Optional
import pandas as pd
import logging

from .expression_evaluator import ExpressionEvaluator

logger = logging.getLogger(__name__)

AGGREGATION_FUNCTION_MAP = {
    "sum": "sum",
    "count": "count",
    "avg": "mean",  # pandas uses 'mean' instead of 'avg'
    "min": "min",
    "max": "max",
    "median": "median",  # Statistical median calculation
    "std": "std",        # Standard deviation computation
}

class DataProcessor:
    def __init__(self) -> None:
        pass
    
    def run_operation(self, df: pd.DataFrame, op: Dict[str, Any]) -> Any:
        if "type" not in op:
            raise ValueError("Operation missing required field 'type'")
        
        op_type = op["type"]
        
        if op.get("filter"):
            try:
                df = self._apply_filter(df, op["filter"])
            except Exception as e:
                raise ValueError(f"Filter expression error: {e}")
        
        if op_type == "aggregation":
            return self._run_aggregation(df, op)
        elif op_type == "groupby":
            result_df = self._run_groupby(df, op)
            return self._post_process_groupby(result_df, op)
        else:
            raise ValueError(f"Unsupported operation type: {op_type}")
    
    def _apply_filter(self, df: pd.DataFrame, filter_expr: str) -> pd.DataFrame:
        expr = ExpressionEvaluator(filter_expr)
        
        mask = df.apply(lambda row: bool(expr.eval(row.to_dict())), axis=1)
        return df[mask]
    
    def _run_aggregation(self, df: pd.DataFrame, op: Dict[str, Any]) -> Dict[str, Any]:
        metrics: Dict[str, List[str]] = op["metrics"]
        
        agg_dict = {}
        for metric, aggs in metrics.items():
            if metric not in df.columns:
                logger.warning(f"Metric '{metric}' not found in DataFrame")
                continue
            
            for agg in aggs:
                if agg not in AGGREGATION_FUNCTION_MAP:
                    raise ValueError(f"Unsupported aggregation: {agg}")
                pandas_agg = AGGREGATION_FUNCTION_MAP[agg]
                result_name = f"{metric}_{agg}"
                
                try:
                    series = pd.to_numeric(df[metric], errors='coerce')
                    agg_dict[result_name] = series.agg(pandas_agg)
                except Exception as e:
                    logger.warning(f"Error aggregating {metric} with {agg}: {e}")
        
        return agg_dict
    
    def _run_groupby(self, df: pd.DataFrame, op: Dict[str, Any]) -> pd.DataFrame:
        group_keys: List[str] = op["group_by"]
        metrics: Dict[str, List[str]] = op["metrics"]
        
        df = df.copy()
        
        agg_specs = {}
        for metric, aggs in metrics.items():
            if metric not in df.columns:
                logger.warning(f"Metric '{metric}' not found in DataFrame")
                continue
            
            for agg in aggs:
                if agg not in AGGREGATION_FUNCTION_MAP:
                    raise ValueError(f"Unsupported aggregation: {agg}")
                
                if metric not in agg_specs:
                    agg_specs[metric] = []
                agg_specs[metric].append(AGGREGATION_FUNCTION_MAP[agg])
        
        for metric in agg_specs.keys():
            df[metric] = pd.to_numeric(df[metric], errors='coerce')
        
        result = df.groupby(group_keys, as_index=False).agg(agg_specs)
        
        result.columns = ['_'.join(col).strip('_') if isinstance(col, tuple) else col 
                         for col in result.columns.values]
        
        result.columns = [col.replace('_mean', '_avg') for col in result.columns]
        
        return result
    
    def _post_process_groupby(
        self, 
        df: pd.DataFrame, 
        op: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        sort_cfg = op.get("sort")
        if sort_cfg:
            by = sort_cfg["by"]
            ascending = sort_cfg.get("order", "desc").lower() == "asc"
            if by in df.columns:
                df = df.sort_values(by=by, ascending=ascending)
        
        limit = op.get("limit")
        if limit is not None:
            df = df.head(limit)
        
        post = op.get("post")
        if post and "top_per" in post:
            top_per = post["top_per"]
            by = post["by"]
            top_n = post["top"]
            
            if top_per in df.columns and by in df.columns:
                df = (df.sort_values(by=by, ascending=False)
                       .groupby(top_per, as_index=False)
                       .head(top_n))
        
        return df.to_dict('records')
