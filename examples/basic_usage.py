"""Basic usage examples for rxdf."""
import pandas as pd
import numpy as np
from rxdf import RxDataFrame, from_csv
import time


def basic_reactive_dataframe():
    """Example 1: Basic reactive DataFrame operations."""
    print("=== Example 1: Basic Reactive DataFrame ===")
    
    # Create initial data
    data = {
        'timestamp': pd.date_range('2024-01-01', periods=10, freq='S'),
        'temperature': np.random.normal(25, 2, 10),
        'humidity': np.random.normal(60, 5, 10)
    }
    
    # Create reactive DataFrame
    rx_df = RxDataFrame(data)
    print("Initial DataFrame:")
    print(rx_df.head())
    
    # Create filtered view
    hot_days = rx_df.filter(lambda df: df['temperature'] > 26)
    print("\nFiltered (temperature > 26):")
    print(hot_days.head())
    
    # Create rolling average
    rolling_temp = rx_df.rolling(window=3).mean()
    print("\nRolling average (window=3):")
    print(rolling_temp.head())
    
    # Update data - all views update automatically
    new_data = {
        'timestamp': pd.date_range('2024-01-01 00:00:10', periods=5, freq='S'),
        'temperature': np.random.normal(28, 2, 5),
        'humidity': np.random.normal(65, 5, 5)
    }
    rx_df.update(pd.concat([rx_df.df, pd.DataFrame(new_data)]))
    
    print("\nAfter update - filtered view automatically updated:")
    print(hot_days.tail())


def reactive_operations():
    """Example 2: Chaining reactive operations."""
    print("\n=== Example 2: Reactive Operations ===")
    
    # Create sample sales data
    dates = pd.date_range('2024-01-01', periods=100, freq='H')
    sales_data = pd.DataFrame({
        'timestamp': dates,
        'product': np.random.choice(['A', 'B', 'C'], 100),
        'quantity': np.random.randint(1, 20, 100),
        'price': np.random.uniform(10, 100, 100)
    })
    sales_data['revenue'] = sales_data['quantity'] * sales_data['price']
    
    rx_sales = RxDataFrame(sales_data)
    
    # Chain operations
    product_stats = (rx_sales
        .filter(lambda df: df['revenue'] > 500)
        .groupby('product')
        .agg({
            'quantity': 'sum',
            'revenue': ['sum', 'mean']
        }))
    
    print("Product statistics (revenue > 500):")
    print(product_stats.df)
    
    # Add new sales - stats update automatically
    new_sales = pd.DataFrame({
        'timestamp': pd.date_range('2024-01-05', periods=10, freq='H'),
        'product': ['A'] * 10,
        'quantity': [50] * 10,
        'price': [20] * 10
    })
    new_sales['revenue'] = new_sales['quantity'] * new_sales['price']
    
    rx_sales.update(pd.concat([rx_sales.df, new_sales]))
    print("\nAfter adding high-value sales:")
    print(product_stats.df)


def event_system_example():
    """Example 3: Event system and alerts."""
    print("\n=== Example 3: Event System ===")
    
    # Create sensor data
    sensor_df = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=10, freq='min'),
        'temperature': np.random.normal(20, 1, 10),
        'pressure': np.random.normal(1013, 5, 10)
    })
    
    # Set up callbacks
    def on_update(df):
        print(f"Data updated! Latest temperature: {df['temperature'].iloc[-1]:.1f}°C")
    
    def temperature_alert(df):
        print(f"⚠️  HIGH TEMPERATURE ALERT: {df['temperature'].max():.1f}°C")
    
    # Subscribe to updates
    sensor_df.on_update(on_update)
    
    # Set up alert
    sensor_df.alert(
        condition=lambda df: df['temperature'].max() > 22,
        action=temperature_alert
    )
    
    # Simulate sensor updates
    print("Simulating sensor updates...")
    for i in range(3):
        time.sleep(1)
        new_reading = pd.DataFrame({
            'timestamp': [pd.Timestamp.now()],
            'temperature': [np.random.normal(20 + i*2, 1, 1)[0]],
            'pressure': [np.random.normal(1013, 5, 1)[0]]
        })
        sensor_df.update(pd.concat([sensor_df.df, new_reading]))


def live_csv_example():
    """Example 4: Live CSV watching."""
    print("\n=== Example 4: Live CSV Watching ===")
    
    # Create a sample CSV file
    sample_data = pd.DataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=10, freq='S'),
        'value': np.random.randn(10).cumsum()
    })
    sample_data.to_csv('live_data.csv', index=False)
    
    # Create reactive DataFrame with file watching
    rx_csv = from_csv('live_data.csv', watch=True)
    
    # Set up processing pipeline
    processed = rx_csv.map(lambda df: df.assign(
        value_squared=df['value'] ** 2,
        value_ma=df['value'].rolling(3, min_periods=1).mean()
    ))
    
    def print_stats(df):
        print(f"Rows: {len(df)}, Mean value: {df['value'].mean():.2f}")
    
    processed.on_update(print_stats)
    
    print("Watching live_data.csv for changes...")
    print("Initial stats:")
    print_stats(processed.df)
    
    # Note: In real usage, the CSV would be updated by external process
    # Here we just demonstrate the concept
    

if __name__ == "__main__":
    basic_reactive_dataframe()
    reactive_operations()
    event_system_example()
    # live_csv_example()  # Uncomment to test file watching
