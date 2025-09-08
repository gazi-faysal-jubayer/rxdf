"""Additional transformation operators for RxDataFrame."""
import pandas as pd
import numpy as np
from typing import Optional, Union, List
from collections import deque
import time
import threading

from ..core import RxDataFrame


def window(rx_df: RxDataFrame, size: int, 
           slide: Optional[int] = None) -> RxDataFrame:
    """Create sliding windows of data.
    
    Args:
        rx_df: Source RxDataFrame
        size: Window size
        slide: Slide interval (defaults to size)
        
    Returns:
        RxDataFrame with windowed data
    """
    slide = slide or size
    windows = deque()
    
    def apply_window(df):
        nonlocal windows
        
        # Add new rows to buffer
        for _, row in df.iterrows():
            windows.append(row)
            
        # Extract complete windows
        result_windows = []
        while len(windows) >= size:
            window_data = list(windows)[:size]
            result_windows.append(pd.DataFrame(window_data))
            
            # Slide window
            for _ in range(slide):
                if windows:
                    windows.popleft()
                    
        if result_windows:
            return pd.concat(result_windows, keys=range(len(result_windows)))
        return pd.DataFrame()
        
    return rx_df.map(apply_window)


def buffer(rx_df: RxDataFrame, size: int) -> RxDataFrame:
    """Buffer data into chunks.
    
    Args:
        rx_df: Source RxDataFrame  
        size: Buffer size
        
    Returns:
        RxDataFrame emitting buffered chunks
    """
    buffer_data = []
    
    def apply_buffer(df):
        nonlocal buffer_data
        buffer_data.extend(df.to_dict('records'))
        
        if len(buffer_data) >= size:
            result = pd.DataFrame(buffer_data[:size])
            buffer_data = buffer_data[size:]
            return result
        return pd.DataFrame()
        
    return rx_df.map(apply_buffer)


def debounce(rx_df: RxDataFrame, delay: float) -> RxDataFrame:
    """Debounce updates - only emit after delay of no changes.
    
    Args:
        rx_df: Source RxDataFrame
        delay: Delay in seconds
        
    Returns:
        Debounced RxDataFrame
    """
    result_df = RxDataFrame()
    timer = None
    lock = threading.Lock()
    
    def schedule_update(df):
        nonlocal timer
        
        with lock:
            # Cancel previous timer
            if timer:
                timer.cancel()
                
            # Schedule new update
            timer = threading.Timer(delay, lambda: result_df.update(df))
            timer.start()
            
    rx_df.on_update(schedule_update)
    
    return result_df


def throttle(rx_df: RxDataFrame, interval: float) -> RxDataFrame:
    """Throttle updates - limit emission rate.
    
    Args:
        rx_df: Source RxDataFrame
        interval: Minimum interval between updates (seconds)
        
    Returns:
        Throttled RxDataFrame
    """
    result_df = RxDataFrame()
    last_update = 0
    
    def throttled_update(df):
        nonlocal last_update
        
        current_time = time.time()
        if current_time - last_update >= interval:
            last_update = current_time
            result_df.update(df)
            
    rx_df.on_update(throttled_update)
    
    return result_df


def distinct(rx_df: RxDataFrame, columns: Optional[List[str]] = None) -> RxDataFrame:
    """Keep only distinct rows.
    
    Args:
        rx_df: Source RxDataFrame
        columns: Columns to check for distinctness
        
    Returns:
        RxDataFrame with distinct rows
    """
    seen = set()
    
    def apply_distinct(df):
        nonlocal seen
        
        # Determine columns to check
        check_cols = columns or list(df.columns)
        
        # Filter distinct rows
        distinct_rows = []
        for _, row in df.iterrows():
            row_key = tuple(row[check_cols])
            if row_key not in seen:
                seen.add(row_key)
                distinct_rows.append(row)
                
        if distinct_rows:
            return pd.DataFrame(distinct_rows)
        return pd.DataFrame()
        
    return rx_df.map(apply_distinct)


def take(rx_df: RxDataFrame, count: int) -> RxDataFrame:
    """Take first n rows.
    
    Args:
        rx_df: Source RxDataFrame
        count: Number of rows to take
        
    Returns:
        RxDataFrame with first n rows
    """
    taken = 0
    result_df = RxDataFrame()
    
    def apply_take(df):
        nonlocal taken
        
        if taken < count:
            to_take = min(len(df), count - taken)
            taken += to_take
            result_df.update(df.head(to_take))
            
    subscription = rx_df.on_update(apply_take)
    
    # Unsubscribe when done
    def check_complete(df):
        if taken >= count:
            subscription.unsubscribe()
            
    result_df.on_update(check_complete)
    
    return result_df


def skip(rx_df: RxDataFrame, count: int) -> RxDataFrame:
    """Skip first n rows.
    
    Args:
        rx_df: Source RxDataFrame
        count: Number of rows to skip
        
    Returns:
        RxDataFrame after skipping n rows
    """
    skipped = 0
    
    def apply_skip(df):
        nonlocal skipped
        
        if skipped >= count:
            return df
            
        to_skip = min(len(df), count - skipped)
        skipped += to_skip
        
        if skipped >= count and len(df) > to_skip:
            return df.iloc[to_skip:]
        return pd.DataFrame()
        
    return rx_df.map(apply_skip)


def sample(rx_df: RxDataFrame, rate: float = 0.1, 
           n: Optional[int] = None) -> RxDataFrame:
    """Sample data at specified rate or count.
    
    Args:
        rx_df: Source RxDataFrame
        rate: Sampling rate (0-1)
        n: Fixed number of samples per update
        
    Returns:
        Sampled RxDataFrame
    """
    def apply_sample(df):
        if n is not None:
            # Fixed count sampling
            sample_size = min(n, len(df))
            return df.sample(n=sample_size)
        else:
            # Rate-based sampling
            return df.sample(frac=rate)
            
    return rx_df.map(apply_sample)
