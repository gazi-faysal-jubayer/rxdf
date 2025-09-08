"""Combinator operators for multiple RxDataFrames."""
import pandas as pd
from typing import List, Optional, Dict, Any
import threading

from ..core import RxDataFrame


def combine_latest(*rx_dfs: RxDataFrame) -> RxDataFrame:
    """Combine latest values from multiple RxDataFrames.
    
    When any source updates, emit combined DataFrame with latest
    values from all sources.
    
    Args:
        *rx_dfs: Source RxDataFrames to combine
        
    Returns:
        Combined RxDataFrame
    """
    result_df = RxDataFrame()
    latest_values = {}
    lock = threading.Lock()
    
    def create_updater(index):
        def update_handler(df):
            with lock:
                latest_values[index] = df
                
                # Combine all latest values
                if len(latest_values) == len(rx_dfs):
                    combined = pd.concat(
                        list(latest_values.values()),
                        keys=list(latest_values.keys()),
                        axis=1
                    )
                    result_df.update(combined)
                    
        return update_handler
    
    # Subscribe to all sources
    for i, rx_df in enumerate(rx_dfs):
        rx_df.on_update(create_updater(i))
        
    return result_df


def zip_frames(*rx_dfs: RxDataFrame, how: str = 'inner') -> RxDataFrame:
    """Zip multiple RxDataFrames together by index.
    
    Args:
        *rx_dfs: Source RxDataFrames to zip
        how: Join method ('inner', 'outer', 'left', 'right')
        
    Returns:
        Zipped RxDataFrame
    """
    result_df = RxDataFrame()
    buffers = {i: [] for i in range(len(rx_dfs))}
    lock = threading.Lock()
    
    def create_updater(index):
        def update_handler(df):
            with lock:
                buffers[index].append(df)
                
                # Check if all have data
                if all(buffers[i] for i in range(len(rx_dfs))):
                    # Take one from each buffer
                    frames = []
                    for i in range(len(rx_dfs)):
                        frames.append(buffers[i].pop(0))
                        
                    # Join frames
                    result = frames[0]
                    for frame in frames[1:]:
                        result = result.join(frame, how=how, rsuffix=f'_{i}')
                        
                    result_df.update(result)
                    
        return update_handler
    
    # Subscribe to all sources
    for i, rx_df in enumerate(rx_dfs):
        rx_df.on_update(create_updater(i))
        
    return result_df


def concat(*rx_dfs: RxDataFrame, axis: int = 0) -> RxDataFrame:
    """Concatenate multiple RxDataFrames.
    
    Args:
        *rx_dfs: Source RxDataFrames to concatenate
        axis: Concatenation axis (0 for rows, 1 for columns)
        
    Returns:
        Concatenated RxDataFrame
    """
    result_df = RxDataFrame()
    
    # Initial concatenation
    if all(hasattr(df, 'df') and not df.df.empty for df in rx_dfs):
        initial = pd.concat([df.df for df in rx_dfs], axis=axis)
        result_df.update(initial)
    
    # Update when any source updates
    def update_concat(_):
        current_dfs = [df.df for df in rx_dfs if not df.df.empty]
        if current_dfs:
            concatenated = pd.concat(current_dfs, axis=axis)
            result_df.update(concatenated)
            
    for rx_df in rx_dfs:
        rx_df.on_update(update_concat)
        
    return result_df
