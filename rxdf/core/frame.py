"""Reactive DataFrame implementation."""
import pandas as pd
import numpy as np
from typing import Callable, Optional, Dict, Any, List, Union, Tuple
from functools import partial
import threading
from datetime import datetime

from .observable import Observable, reactive_method
from .series import RxSeries


class RxDataFrame(Observable):
    """Reactive DataFrame with automatic update propagation."""
    
    def __init__(self, data=None, **kwargs):
        """Initialize a reactive DataFrame.
        
        Args:
            data: Input data (dict, list, pandas DataFrame, etc.)
            **kwargs: Additional arguments passed to pandas DataFrame
        """
        super().__init__()
        
        # Store the underlying pandas DataFrame
        if isinstance(data, pd.DataFrame):
            self._df = data.copy()
        else:
            self._df = pd.DataFrame(data, **kwargs)
            
        # Store transformation pipeline
        self._pipeline: List[Tuple[str, Callable]] = []
        self._parent: Optional[RxDataFrame] = None
        self._children: List[weakref.ref] = []
        
        # Cache for lazy evaluation
        self._cached_result: Optional[pd.DataFrame] = None
        self._cache_valid = True
        
        # Event handlers
        self._update_handlers: List[Callable] = []
        self._alert_conditions: List[Tuple[Callable, Callable]] = []
        
        # Threading lock for concurrent access
        self._data_lock = threading.RLock()
        
    @property
    def df(self) -> pd.DataFrame:
        """Get the underlying pandas DataFrame."""
        with self._data_lock:
            if not self._cache_valid:
                self._recompute()
            return self._cached_result if self._cached_result is not None else self._df
    
    @property
    def shape(self) -> Tuple[int, int]:
        """Get the shape of the DataFrame."""
        return self.df.shape
    
    @property
    def columns(self) -> pd.Index:
        """Get column names."""
        return self.df.columns
    
    @property
    def index(self) -> pd.Index:
        """Get index."""
        return self.df.index
    
    def __getitem__(self, key):
        """Get column(s) or rows."""
        result = self.df[key]
        if isinstance(result, pd.Series):
            return RxSeries(result, parent=self, key=key)
        elif isinstance(result, pd.DataFrame):
            rx_result = RxDataFrame(result)
            rx_result._parent = self
            return rx_result
        return result
    
    def __setitem__(self, key, value):
        """Set column values."""
        with self._data_lock:
            self._df[key] = value
            self._invalidate_cache()
    
    @reactive_method
    def update(self, new_data: Union[pd.DataFrame, Dict, List]):
        """Update the DataFrame with new data."""
        with self._data_lock:
            if isinstance(new_data, pd.DataFrame):
                self._df = new_data.copy()
            elif isinstance(new_data, dict):
                # Update existing columns or add new ones
                for col, values in new_data.items():
                    self._df[col] = values
            else:
                raise ValueError(f"Unsupported data type: {type(new_data)}")
            
            self._invalidate_cache()
            self._check_alerts()
            
    def _invalidate_cache(self):
        """Mark cache as invalid and propagate to children."""
        self._cache_valid = False
        
        # Propagate to children
        for child_ref in self._children:
            child = child_ref()
            if child:
                child._invalidate_cache()
                
    def _recompute(self):
        """Recompute the DataFrame by applying the pipeline."""
        with self._data_lock:
            if self._parent:
                result = self._parent.df.copy()
            else:
                result = self._df.copy()
                
            # Apply transformation pipeline
            for op_name, op_func in self._pipeline:
                result = op_func(result)
                
            self._cached_result = result
            self._cache_valid = True
            
    def _check_alerts(self):
        """Check and trigger alert conditions."""
        df = self.df
        for condition, action in self._alert_conditions:
            try:
                if condition(df):
                    action(df)
            except Exception as e:
                print(f"Error in alert condition: {e}")
    
    # Reactive operators
    def filter(self, func: Callable[[pd.DataFrame], pd.Series]) -> 'RxDataFrame':
        """Filter rows based on a condition.
        
        Args:
            func: Function that takes DataFrame and returns boolean Series
            
        Returns:
            New RxDataFrame with filter applied
        """
        def apply_filter(df):
            mask = func(df)
            return df[mask]
        
        return self._create_child_with_operation("filter", apply_filter)
    
    def map(self, func: Callable[[pd.DataFrame], pd.DataFrame]) -> 'RxDataFrame':
        """Apply a transformation function.
        
        Args:
            func: Function that transforms the DataFrame
            
        Returns:
            New RxDataFrame with transformation applied
        """
        return self._create_child_with_operation("map", func)
    
    def select(self, columns: List[str]) -> 'RxDataFrame':
        """Select specific columns.
        
        Args:
            columns: List of column names to select
            
        Returns:
            New RxDataFrame with selected columns
        """
        def select_cols(df):
            return df[columns]
        
        return self._create_child_with_operation("select", select_cols)
    
    def groupby(self, by: Union[str, List[str]]) -> 'RxGroupBy':
        """Group by columns.
        
        Args:
            by: Column(s) to group by
            
        Returns:
            RxGroupBy object for aggregation
        """
        return RxGroupBy(self, by)
    
    def rolling(self, window: int, **kwargs) -> 'RxRolling':
        """Create rolling window.
        
        Args:
            window: Size of the moving window
            **kwargs: Additional arguments for pandas rolling
            
        Returns:
            RxRolling object for rolling calculations
        """
        return RxRolling(self, window, **kwargs)
    
    def merge(self, other: 'RxDataFrame', **kwargs) -> 'RxDataFrame':
        """Merge with another RxDataFrame.
        
        Args:
            other: RxDataFrame to merge with
            **kwargs: Arguments passed to pandas merge
            
        Returns:
            New merged RxDataFrame
        """
        def apply_merge(df):
            return pd.merge(df, other.df, **kwargs)
        
        result = self._create_child_with_operation("merge", apply_merge)
        
        # Subscribe to changes in the other DataFrame
        other.subscribe(lambda _: result._invalidate_cache())
        
        return result
    
    def _create_child_with_operation(self, op_name: str, op_func: Callable) -> 'RxDataFrame':
        """Create a child DataFrame with an operation applied."""
        child = RxDataFrame()
        child._parent = self
        child._pipeline = self._pipeline + [(op_name, op_func)]
        
        # Register child
        self._children.append(weakref.ref(child))
        
        # Subscribe child to parent updates
        self.subscribe(lambda _: child._notify(child))
        
        return child
    
    # Event system
    def on_update(self, callback: Callable[[pd.DataFrame], None]) -> 'Subscription':
        """Register a callback for data updates.
        
        Args:
            callback: Function called with updated DataFrame
            
        Returns:
            Subscription object
        """
        def wrapped_callback(_):
            callback(self.df)
            
        return self.subscribe(wrapped_callback)
    
    def alert(self, condition: Callable[[pd.DataFrame], bool], 
              action: Callable[[pd.DataFrame], None]) -> None:
        """Set up an alert condition.
        
        Args:
            condition: Function that returns True when alert should trigger
            action: Function to call when condition is met
        """
        self._alert_conditions.append((condition, action))
        
    # Conversion methods
    def to_pandas(self) -> pd.DataFrame:
        """Convert to pandas DataFrame."""
        return self.df.copy()
    
    def snapshot(self) -> pd.DataFrame:
        """Get current snapshot as pandas DataFrame."""
        return self.to_pandas()
    
    # Display methods
    def __repr__(self):
        return f"RxDataFrame({self.shape[0]} rows × {self.shape[1]} columns)\n{self.df.__repr__()}"
    
    def __str__(self):
        return self.__repr__()
    
    def head(self, n: int = 5) -> pd.DataFrame:
        """Get first n rows."""
        return self.df.head(n)
    
    def tail(self, n: int = 5) -> pd.DataFrame:
        """Get last n rows."""
        return self.df.tail(n)
    
    def describe(self) -> pd.DataFrame:
        """Generate descriptive statistics."""
        return self.df.describe()


class RxGroupBy:
    """Reactive GroupBy object."""
    
    def __init__(self, parent: RxDataFrame, by: Union[str, List[str]]):
        self.parent = parent
        self.by = by
        
    def aggregate(self, func: Union[str, Dict[str, str], Callable]) -> RxDataFrame:
        """Apply aggregation function."""
        def apply_groupby(df):
            return df.groupby(self.by).agg(func).reset_index()
        
        return self.parent._create_child_with_operation("groupby", apply_groupby)
    
    agg = aggregate  # Alias


class RxRolling:
    """Reactive Rolling window object."""
    
    def __init__(self, parent: RxDataFrame, window: int, **kwargs):
        self.parent = parent
        self.window = window
        self.kwargs = kwargs
        
    def mean(self) -> RxDataFrame:
        """Calculate rolling mean."""
        def apply_rolling(df):
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            result = df.copy()
            for col in numeric_cols:
                result[f"{col}_rolling_mean"] = df[col].rolling(self.window, **self.kwargs).mean()
            return result
        
        return self.parent._create_child_with_operation("rolling_mean", apply_rolling)
    
    def std(self) -> RxDataFrame:
        """Calculate rolling standard deviation."""
        def apply_rolling(df):
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            result = df.copy()
            for col in numeric_cols:
                result[f"{col}_rolling_std"] = df[col].rolling(self.window, **self.kwargs).std()
            return result
        
        return self.parent._create_child_with_operation("rolling_std", apply_rolling)
    
    def sum(self) -> RxDataFrame:
        """Calculate rolling sum."""
        def apply_rolling(df):
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            result = df.copy()
            for col in numeric_cols:
                result[f"{col}_rolling_sum"] = df[col].rolling(self.window, **self.kwargs).sum()
            return result
        
        return self.parent._create_child_with_operation("rolling_sum", apply_rolling)


import weakref
