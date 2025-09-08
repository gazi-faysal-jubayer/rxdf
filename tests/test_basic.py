"""Basic tests for rxdf package."""
import pytest
import pandas as pd
import numpy as np
from rxdf import RxDataFrame
import time


def test_rxdataframe_creation():
    """Test creating RxDataFrame from various sources."""
    # From dictionary
    df1 = RxDataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
    assert df1.shape == (3, 2)
    assert list(df1.columns) == ['a', 'b']
    
    # From pandas DataFrame
    pdf = pd.DataFrame({'x': [1, 2], 'y': [3, 4]})
    df2 = RxDataFrame(pdf)
    assert df2.shape == (2, 2)
    
    # Empty DataFrame
    df3 = RxDataFrame()
    assert df3.shape[0] == 0


def test_reactive_updates():
    """Test reactive update propagation."""
    # Create base DataFrame
    rx_df = RxDataFrame({'value': [1, 2, 3]})
    
    # Create derived DataFrame
    doubled = rx_df.map(lambda df: df.assign(doubled=df['value'] * 2))
    
    # Check initial state
    assert list(doubled.df['doubled']) == [2, 4, 6]
    
    # Update base DataFrame
    rx_df.update(pd.DataFrame({'value': [4, 5, 6]}))
    
    # Check derived DataFrame updated
    assert list(doubled.df['doubled']) == [8, 10, 12]


def test_filter_operator():
    """Test filter operator."""
    rx_df = RxDataFrame({
        'name': ['Alice', 'Bob', 'Charlie'],
        'age': [25, 30, 35]
    })
    
    # Filter age > 28
    adults = rx_df.filter(lambda df: df['age'] > 28)
    assert len(adults.df) == 2
    assert list(adults.df['name']) == ['Bob', 'Charlie']
    
    # Update original
    rx_df.update(pd.DataFrame({
        'name': ['Alice', 'Bob', 'Charlie', 'David'],
        'age': [29, 30, 35, 27]
    }))
    
    # Check filter updated
    assert len(adults.df) == 3
    assert 'Alice' in list(adults.df['name'])


def test_groupby_operator():
    """Test groupby operator."""
    rx_df = RxDataFrame({
        'category': ['A', 'B', 'A', 'B', 'A'],
        'value': [10, 20, 15, 25, 12]
    })
    
    # Group by category and sum
    grouped = rx_df.groupby('category').agg({'value': 'sum'})
    
    assert len(grouped.df) == 2
    assert grouped.df.loc[grouped.df['category'] == 'A', 'value'].iloc[0] == 37
    assert grouped.df.loc[grouped.df['category'] == 'B', 'value'].iloc[0] == 45


def test_rolling_operator():
    """Test rolling window operator."""
    rx_df = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=5, freq='D'),
        'value': [1, 2, 3, 4, 5]
    })
    
    # Rolling mean with window of 3
    rolling = rx_df.rolling(window=3).mean()
    
    # Check rolling mean calculated
    assert 'value_rolling_mean' in rolling.df.columns
    # First two values should be NaN due to window size
    assert pd.isna(rolling.df['value_rolling_mean'].iloc[0])
    assert pd.isna(rolling.df['value_rolling_mean'].iloc[1])
    assert rolling.df['value_rolling_mean'].iloc[2] == 2.0  # (1+2+3)/3


def test_event_system():
    """Test event callbacks and alerts."""
    rx_df = RxDataFrame({'value': [1, 2, 3]})
    
    # Track updates
    update_count = 0
    update_values = []
    
    def on_update(df):
        nonlocal update_count
        update_count += 1
        update_values.append(df['value'].max())
    
    # Subscribe to updates
    subscription = rx_df.on_update(on_update)
    
    # Trigger updates
    rx_df.update(pd.DataFrame({'value': [4, 5, 6]}))
    rx_df.update(pd.DataFrame({'value': [7, 8, 9]}))
    
    assert update_count == 2
    assert update_values == [6, 9]
    
    # Test alerts
    alert_triggered = False
    
    def high_value_alert(df):
        nonlocal alert_triggered
        alert_triggered = True
    
    rx_df.alert(
        condition=lambda df: df['value'].max() > 10,
        action=high_value_alert
    )
    
    # Should not trigger
    rx_df.update(pd.DataFrame({'value': [8, 9, 10]}))
    assert not alert_triggered
    
    # Should trigger
    rx_df.update(pd.DataFrame({'value': [10, 11, 12]}))
    assert alert_triggered


def test_chained_operations():
    """Test chaining multiple operations."""
    rx_df = RxDataFrame({
        'product': ['A', 'B', 'A', 'B', 'C', 'A'],
        'sales': [100, 200, 150, 250, 300, 120],
        'cost': [50, 120, 70, 140, 200, 60]
    })
    
    # Chain: add profit -> filter profitable -> group by product -> sum
    result = (rx_df
              .map(lambda df: df.assign(profit=df['sales'] - df['cost']))
              .filter(lambda df: df['profit'] > 50)
              .groupby('product')
              .agg({'profit': 'sum', 'sales': 'count'}))
    
    # Check results
    assert 'profit' in result.df.columns
    assert len(result.df) <= 3  # At most 3 products


def test_select_operator():
    """Test column selection."""
    rx_df = RxDataFrame({
        'a': [1, 2, 3],
        'b': [4, 5, 6],
        'c': [7, 8, 9]
    })
    
    # Select specific columns
    selected = rx_df.select(['a', 'c'])
    
    assert list(selected.df.columns) == ['a', 'c']
    assert selected.shape == (3, 2)


def test_merge_operator():
    """Test merging reactive DataFrames."""
    df1 = RxDataFrame({
        'id': [1, 2, 3],
        'name': ['Alice', 'Bob', 'Charlie']
    })
    
    df2 = RxDataFrame({
        'id': [1, 2, 3],
        'age': [25, 30, 35]
    })
    
    # Merge on id
    merged = df1.merge(df2, on='id')
    
    assert len(merged.df) == 3
    assert 'name' in merged.df.columns
    assert 'age' in merged.df.columns
    
    # Update one DataFrame
    df2.update(pd.DataFrame({
        'id': [1, 2, 3],
        'age': [26, 31, 36]
    }))
    
    # Check merged DataFrame updated
    assert merged.df.loc[merged.df['id'] == 1, 'age'].iloc[0] == 26


def test_concurrent_updates():
    """Test thread-safe concurrent updates."""
    import threading
    
    rx_df = RxDataFrame({'value': list(range(100))})
    
    def update_worker(start_val):
        for i in range(10):
            new_data = pd.DataFrame({
                'value': [start_val + i]
            })
            rx_df.update(pd.concat([rx_df.df, new_data]))
            time.sleep(0.01)
    
    # Start multiple threads
    threads = []
    for i in range(5):
        t = threading.Thread(target=update_worker, args=(i * 100,))
        threads.append(t)
        t.start()
    
    # Wait for completion
    for t in threads:
        t.join()
    
    # Should have original 100 + 5 threads * 10 updates = 150 rows
    assert len(rx_df.df) == 150


if __name__ == "__main__":
    # Run tests
    test_rxdataframe_creation()
    test_reactive_updates()
    test_filter_operator()
    test_groupby_operator()
    test_rolling_operator()
    test_event_system()
    test_chained_operations()
    test_select_operator()
    test_merge_operator()
    test_concurrent_updates()
    
    print("All tests passed!")
