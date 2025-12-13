from __future__ import annotations
from typing import Dict, Optional
import pandas as pd
import logging
import os

from .expression_evaluator import ExpressionEvaluator
from .chunk_processor import should_use_chunking

logger = logging.getLogger(__name__)

def load_dataset(
    filepath: str, 
    use_chunking: bool = None,
    chunk_threshold_mb: int = 500,
    **kwargs
) -> pd.DataFrame:
    try:
        if use_chunking is None:
            use_chunking = should_use_chunking(filepath, chunk_threshold_mb)
        
        if use_chunking:
            logger.info(f"Using chunked loading for large file: {filepath}")
            chunks = []
            for chunk in pd.read_csv(filepath, chunksize=100_000, **kwargs):
                chunks.append(chunk)
            logger.info(f"Loaded {len(chunks)} chunks, concatenating...")
            return pd.concat(chunks, ignore_index=True)
        else:
            return pd.read_csv(filepath, **kwargs)
            
    except FileNotFoundError:
        raise FileNotFoundError(f"CSV file not found: {filepath}")
    except pd.errors.EmptyDataError:
        raise ValueError(f"CSV file is empty: {filepath}")
    except pd.errors.ParserError as e:
        raise ValueError(f"Invalid CSV format in {filepath}: {e}")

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
