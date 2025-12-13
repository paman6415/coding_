from __future__ import annotations
from typing import Dict, Any, List, Iterator
import pandas as pd
import logging

try:
    from tqdm import tqdm
    HAS_TQDM = True
except ImportError:
    HAS_TQDM = False
    tqdm = None

logger = logging.getLogger(__name__)


class ChunkProcessor:
    def __init__(self, chunk_size: int = 100_000):
        self.chunk_size = chunk_size
    
    def load_in_chunks(
        self, 
        filepath: str, 
        use_columns: List[str] = None,
        show_progress: bool = True
    ) -> Iterator[pd.DataFrame]:
        try:
            if show_progress:
                total_rows = sum(1 for _ in open(filepath)) - 1  # -1 for header
                total_chunks = (total_rows // self.chunk_size) + 1
                logger.info(f"Processing {total_rows:,} rows in {total_chunks} chunks")
            
            chunk_iterator = pd.read_csv(
                filepath,
                chunksize=self.chunk_size,
                usecols=use_columns
            )
            
            if show_progress and HAS_TQDM:
                chunk_iterator = tqdm(
                    chunk_iterator, 
                    total=total_chunks,
                    desc="Processing chunks",
                    unit="chunk"
                )
            elif show_progress:
                logger.info(f"Processing {total_chunks} chunks (install tqdm for progress bar)")
            
            for chunk in chunk_iterator:
                yield chunk
                
        except FileNotFoundError:
            raise FileNotFoundError(f"CSV file not found: {filepath}")
        except Exception as e:
            raise ValueError(f"Error reading CSV in chunks: {e}")
    
    def process_aggregation_chunked(
        self,
        filepath: str,
        metrics: Dict[str, List[str]],
        use_columns: List[str] = None,
        show_progress: bool = True
    ) -> Dict[str, Any]:
        from .data_processor import AGGREGATION_FUNCTION_MAP
        
        partial_results = {}
        total_count = 0
        
        for chunk in self.load_in_chunks(filepath, use_columns, show_progress):
            total_count += len(chunk)
            
            for metric, aggs in metrics.items():
                if metric not in chunk.columns:
                    continue
                
                series = pd.to_numeric(chunk[metric], errors='coerce')
                
                for agg in aggs:
                    key = f"{metric}_{agg}"
                    
                    if agg == "sum":
                        partial_results[key] = partial_results.get(key, 0) + series.sum()
                    elif agg == "count":
                        partial_results[key] = partial_results.get(key, 0) + series.count()
                    elif agg == "min":
                        chunk_min = series.min()
                        if key not in partial_results:
                            partial_results[key] = chunk_min
                        else:
                            partial_results[key] = min(partial_results[key], chunk_min)
                    elif agg == "max":
                        chunk_max = series.max()
                        if key not in partial_results:
                            partial_results[key] = chunk_max
                        else:
                            partial_results[key] = max(partial_results[key], chunk_max)
                    elif agg in ["avg", "mean"]:
                        sum_key = f"{metric}_sum_for_avg"
                        count_key = f"{metric}_count_for_avg"
                        partial_results[sum_key] = partial_results.get(sum_key, 0) + series.sum()
                        partial_results[count_key] = partial_results.get(count_key, 0) + series.count()
        
        final_results = {}
        for key, value in partial_results.items():
            if "_sum_for_avg" in key or "_count_for_avg" in key:
                continue
            final_results[key] = value
        
        for metric, aggs in metrics.items():
            if "avg" in aggs:
                sum_key = f"{metric}_sum_for_avg"
                count_key = f"{metric}_count_for_avg"
                if sum_key in partial_results and count_key in partial_results:
                    if partial_results[count_key] > 0:
                        final_results[f"{metric}_avg"] = (
                            partial_results[sum_key] / partial_results[count_key]
                        )
        
        logger.info(f"Processed {total_count:,} total rows")
        return final_results
    
    def process_groupby_chunked(
        self,
        filepath: str,
        group_by: List[str],
        metrics: Dict[str, List[str]],
        use_columns: List[str] = None,
        show_progress: bool = True
    ) -> pd.DataFrame:
        from .data_processor import AGGREGATION_FUNCTION_MAP
        
        partial_dfs = []
        
        for chunk in self.load_in_chunks(filepath, use_columns, show_progress):
            agg_specs = {}
            for metric, aggs in metrics.items():
                if metric not in chunk.columns:
                    continue
                agg_specs[metric] = []
                for agg in aggs:
                    if agg in AGGREGATION_FUNCTION_MAP:
                        agg_specs[metric].append(AGGREGATION_FUNCTION_MAP[agg])
            
            for metric in agg_specs.keys():
                chunk[metric] = pd.to_numeric(chunk[metric], errors='coerce')
            
            chunk_result = chunk.groupby(group_by, as_index=False).agg(agg_specs)
            
            chunk_result.columns = [
                '_'.join(col).strip('_') if isinstance(col, tuple) else col 
                for col in chunk_result.columns.values
            ]
            
            chunk_result.columns = [
                col.replace('_mean', '_avg') for col in chunk_result.columns
            ]
            
            partial_dfs.append(chunk_result)
        
        if not partial_dfs:
            return pd.DataFrame()
        
        logger.info(f"Combining {len(partial_dfs)} partial results")
        combined = pd.concat(partial_dfs, ignore_index=True)
        
        metric_cols = [col for col in combined.columns if col not in group_by]
        
        final_agg = {}
        for col in metric_cols:
            if '_sum' in col or '_count' in col or '_min' in col or '_max' in col:
                if '_sum' in col or '_count' in col:
                    final_agg[col] = 'sum'
                elif '_min' in col:
                    final_agg[col] = 'min'
                elif '_max' in col:
                    final_agg[col] = 'max'
            elif '_avg' in col:
                final_agg[col] = 'mean'
        
        result = combined.groupby(group_by, as_index=False).agg(final_agg)
        
        logger.info(f"Final result: {len(result)} groups")
        return result


def should_use_chunking(filepath: str, threshold_mb: int = 500) -> bool:
    import os
    
    try:
        file_size_mb = os.path.getsize(filepath) / (1024 * 1024)
        logger.info(f"File size: {file_size_mb:.2f} MB")
        return file_size_mb > threshold_mb
    except Exception:
        return False
