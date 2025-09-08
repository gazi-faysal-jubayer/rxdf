"""Reactive Series implementation."""
import pandas as pd
import numpy as np
from typing import Optional, Any, Callable
import weakref

from .observable import Observable, reactive_method


class RxSeries(Observable):
    """Reactive Series with automatic update propagation."""
    
    def __init__(self, data=None, parent=None, key=None, **kwargs):
        """Initialize a reactive Series.
        
        Args:
            data: Input data
            parent: Parent RxDataFrame if this is a column view
            key: Column key if this is a column view
            **kwargs: Additional arguments passed to pandas Series
        """
        super().__init__()
        
        if isinstance(data, pd.Series):
            self._series = data.copy()
        else:
            self._series = pd.Series(data, **kwargs)
            
        self._parent = parent
        self._key = key
        
        # Subscribe to parent updates if this is a column view
        if parent:
            parent.subscribe(lambda _: self._update_from_parent())
            
    def _update_from_parent(self):
        """Update series data from parent DataFrame."""
        if self._parent and self._key:
            self._series = self._parent.df[self._key].copy()
            self._notify(self)
            
    @property
    def series(self) -> pd.Series:
        """Get the underlying pandas Series."""
        return self._series
    
    @property
    def values(self) -> np.ndarray:
        """Get values as numpy array."""
        return self._series.values
    
    @property
    def index(self) -> pd.Index:
        """Get index."""
        return self._series.index
    
    @property
    def name(self) -> Any:
        """Get series name."""
        return self._series.name
    
    @reactive_method
    def update(self, new_data):
        """Update the Series with new data."""
        if isinstance(new_data, pd.Series):
            self._series = new_data.copy()
        else:
            self._series = pd.Series(new_data)
            
    # Reactive operations
    def map(self, func: Callable) -> 'RxSeries':
        """Apply a function element-wise."""
        result = RxSeries(self._series.map(func))
        
        # Subscribe to updates
        self.subscribe(lambda _: result.update(self._series.map(func)))
        
        return result
    
    def filter(self, func: Callable) -> 'RxSeries':
        """Filter elements based on condition."""
        mask = self._series.map(func)
        result = RxSeries(self._series[mask])
        
        # Subscribe to updates
        def update_filter(_):
            mask = self._series.map(func)
            result.update(self._series[mask])
            
        self.subscribe(update_filter)
        
        return result
    
    # Statistical operations
    def mean(self) -> float:
        """Calculate mean."""
        return self._series.mean()
    
    def std(self) -> float:
        """Calculate standard deviation."""
        return self._series.std()
    
    def sum(self) -> Any:
        """Calculate sum."""
        return self._series.sum()
    
    def min(self) -> Any:
        """Get minimum value."""
        return self._series.min()
    
    def max(self) -> Any:
        """Get maximum value."""
        return self._series.max()
    
    # Conversion
    def to_pandas(self) -> pd.Series:
        """Convert to pandas Series."""
        return self._series.copy()
    
    # Display
    def __repr__(self):
        return f"RxSeries(length={len(self._series)})\n{self._series.__repr__()}"
    
    def __str__(self):
        return self.__repr__()
    
    def __len__(self):
        return len(self._series)
    
    def __getitem__(self, key):
        return self._series[key]
    
    def __setitem__(self, key, value):
        self._series[key] = value
        self._notify(self)
