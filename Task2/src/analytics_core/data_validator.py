from __future__ import annotations
import logging
from typing import Dict, Any, List, Optional
import pandas as pd
import numpy as np

logger = logging.getLogger(__name__)


class DataQualityReport:
    def __init__(self):
        self.total_rows: int = 0
        self.total_columns: int = 0
        self.rows_after_cleaning: int = 0
        self.columns_dropped: List[str] = []
        self.null_counts: Dict[str, int] = {}
        self.null_percentages: Dict[str, float] = {}
        self.duplicate_rows: int = 0
        self.memory_usage_mb: float = 0.0
        self.warnings: List[str] = []
        self.errors: List[str] = []
        self.cleaning_actions: List[str] = []
    
    def has_errors(self) -> bool:
        return len(self.errors) > 0
    
    def has_warnings(self) -> bool:
        return len(self.warnings) > 0
    
    def summary(self) -> str:
        lines = [
            "\n" + "="*70,
            "DATA QUALITY REPORT",
            "="*70,
            f"Original Size: {self.total_rows:,} rows × {self.total_columns} columns",
            f"After Cleaning: {self.rows_after_cleaning:,} rows × {self.total_columns - len(self.columns_dropped)} columns",
            f"Memory Usage: {self.memory_usage_mb:.2f} MB",
            ""
        ]
        
        if self.duplicate_rows > 0:
            lines.append(f"Duplicates Found: {self.duplicate_rows:,} rows ({self.duplicate_rows/self.total_rows*100:.1f}%)")
            lines.append("")
        
        if self.null_counts:
            lines.append("Missing Values:")
            for col, count in sorted(self.null_counts.items(), key=lambda x: x[1], reverse=True)[:10]:
                pct = self.null_percentages.get(col, 0)
                lines.append(f"   - {col}: {count:,} ({pct:.1f}%)")
            if len(self.null_counts) > 10:
                lines.append(f"   ... and {len(self.null_counts) - 10} more columns")
            lines.append("")
        
        if self.columns_dropped:
            lines.append(f"Columns Dropped ({len(self.columns_dropped)}):")
            for col in self.columns_dropped[:5]:
                lines.append(f"   - {col}")
            if len(self.columns_dropped) > 5:
                lines.append(f"   ... and {len(self.columns_dropped) - 5} more")
            lines.append("")
        
        if self.cleaning_actions:
            lines.append("Cleaning Actions:")
            for action in self.cleaning_actions:
                lines.append(f"   - {action}")
            lines.append("")
        
        if self.warnings:
            lines.append("WARNINGS:")
            for w in self.warnings:
                lines.append(f"   - {w}")
            lines.append("")
        
        if self.errors:
            lines.append("ERRORS:")
            for e in self.errors:
                lines.append(f"   - {e}")
            lines.append("")
        
        if self.has_errors():
            lines.append("Status: FAILED - Critical errors found")
        elif self.has_warnings():
            lines.append("Status: PASSED WITH WARNINGS")
        else:
            lines.append("Status: PASSED - Data quality is good")
        
        lines.append("="*70 + "\n")
        return "\n".join(lines)


class DataValidator:
    def __init__(self, validation_config: Optional[Dict[str, Any]] = None):
        self.config = validation_config or {}
        self.null_threshold = self.config.get("null_threshold", 90.0)
        self.drop_duplicates = self.config.get("drop_duplicates", True)
        self.fill_nulls = self.config.get("fill_nulls", None)
        self.required_columns = self.config.get("required_columns", [])
        self.drop_columns = self.config.get("drop_columns", [])
        self.detect_outliers = self.config.get("detect_outliers", False)
        self.outlier_threshold = self.config.get("outlier_threshold", 3.0)
    
    def validate_and_clean(self, df: pd.DataFrame) -> tuple[pd.DataFrame, DataQualityReport]:
        report = DataQualityReport()
        report.total_rows = len(df)
        report.total_columns = len(df.columns)
        
        logger.info(f"Starting validation: {report.total_rows:,} rows, {report.total_columns} columns")
        
        if self.drop_columns:
            existing_drop_cols = [col for col in self.drop_columns if col in df.columns]
            if existing_drop_cols:
                df = df.drop(columns=existing_drop_cols)
                report.columns_dropped.extend(existing_drop_cols)
                report.cleaning_actions.append(f"Dropped {len(existing_drop_cols)} specified columns")
        
        missing_required = [col for col in self.required_columns if col not in df.columns]
        if missing_required:
            report.errors.append(f"Missing required columns: {', '.join(missing_required)}")
            return df, report
        
        df, null_report = self._analyze_and_handle_nulls(df, report)
        
        for col in self.required_columns:
            if col in df.columns:
                if df[col].isna().all():
                    report.errors.append(f"Required column '{col}' is entirely null")
        
        if self.drop_duplicates:
            original_len = len(df)
            df = df.drop_duplicates()
            duplicates_removed = original_len - len(df)
            report.duplicate_rows = duplicates_removed
            if duplicates_removed > 0:
                report.cleaning_actions.append(f"Removed {duplicates_removed:,} duplicate rows")
                report.warnings.append(f"Found {duplicates_removed:,} duplicate rows")
        
        if self.detect_outliers:
            outlier_info = self._detect_outliers(df)
            if outlier_info:
                report.warnings.extend(outlier_info)
        
        report.rows_after_cleaning = len(df)
        report.memory_usage_mb = df.memory_usage(deep=True).sum() / (1024 * 1024)
        
        if len(df) == 0:
            report.errors.append("Dataset is empty after cleaning")
        
        logger.info(f"Validation complete: {len(df):,} rows remaining")
        
        return df, report
    
    def _analyze_and_handle_nulls(
        self, 
        df: pd.DataFrame, 
        report: DataQualityReport
    ) -> tuple[pd.DataFrame, Dict[str, int]]:
        columns_to_drop = []
        
        for col in df.columns:
            null_count = df[col].isna().sum()
            if null_count > 0:
                null_pct = (null_count / len(df)) * 100
                report.null_counts[col] = null_count
                report.null_percentages[col] = null_pct
                
                if null_pct > self.null_threshold:
                    columns_to_drop.append(col)
                    logger.warning(f"Column '{col}' has {null_pct:.1f}% nulls (threshold: {self.null_threshold}%)")
        
        if columns_to_drop:
            df = df.drop(columns=columns_to_drop)
            report.columns_dropped.extend(columns_to_drop)
            report.cleaning_actions.append(
                f"Dropped {len(columns_to_drop)} columns with >{self.null_threshold}% nulls"
            )
        
        if self.fill_nulls and not df.empty:
            df = self._fill_null_values(df, self.fill_nulls)
            report.cleaning_actions.append(f"Filled nulls using '{self.fill_nulls}' strategy")
        
        return df, report.null_counts
    
    def _fill_null_values(self, df: pd.DataFrame, strategy: str) -> pd.DataFrame:
        df = df.copy()
        
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        text_cols = df.select_dtypes(include=['object']).columns
        
        if strategy == 'mean':
            df[numeric_cols] = df[numeric_cols].fillna(df[numeric_cols].mean())
        elif strategy == 'median':
            df[numeric_cols] = df[numeric_cols].fillna(df[numeric_cols].median())
        elif strategy == 'mode':
            for col in df.columns:
                if not df[col].isna().all():
                    mode_val = df[col].mode()
                    if not mode_val.empty:
                        df[col] = df[col].fillna(mode_val[0])
        elif strategy == 'zero':
            df = df.fillna(0)
        elif strategy == 'forward':
            df = df.fillna(method='ffill')
        elif strategy == 'backward':
            df = df.fillna(method='bfill')
        elif strategy == 'drop':
            df = df.dropna()
        else:
            logger.warning(f"Unknown fill strategy: {strategy}")
        
        return df
    
    def _detect_outliers(self, df: pd.DataFrame) -> List[str]:
        outlier_info = []
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        
        for col in numeric_cols:
            if df[col].notna().sum() > 0:  # Only if column has data
                z_scores = np.abs((df[col] - df[col].mean()) / df[col].std())
                outliers = (z_scores > self.outlier_threshold).sum()
                
                if outliers > 0:
                    outlier_pct = (outliers / len(df)) * 100
                    outlier_info.append(
                        f"Column '{col}' has {outliers:,} outliers ({outlier_pct:.1f}%) "
                        f"(Z-score > {self.outlier_threshold})"
                    )
        
        return outlier_info


def quick_validate(df: pd.DataFrame) -> DataQualityReport:
    validator = DataValidator()
    _, report = validator.validate_and_clean(df.copy())
    return report
