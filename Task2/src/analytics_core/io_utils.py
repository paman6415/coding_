from __future__ import annotations
from typing import Dict, Optional
import pandas as pd
import logging

from .expression import ExpressionEvaluator

logger = logging.getLogger(__name__)

def load_dataset(filepath: str, **kwargs) -> pd.DataFrame:
    return pd.read_csv(filepath, **kwargs)

def compute_derived_columns(
    df: pd.DataFrame, 
    derived: Dict[str, str]
) -> pd.DataFrame:
    if not derived:
        return df
    
    df = df.copy()
    
    compiled = {name: ExpressionEvaluator(expr) for name, expr in derived.items()}
    
    for name, expr in compiled.items():
        try:
            df[name] = df.apply(lambda row: expr.eval(row.to_dict()), axis=1)
        except Exception as e:
            logger.warning(f"Error computing derived field '{name}': {e}")
            df[name] = None
    
    return df
