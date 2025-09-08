"""Reactive visualization examples."""
import pandas as pd
import numpy as np
from rxdf import RxDataFrame, from_api, Dashboard
import time
import threading


def live_plot_example():
    """Example: Live updating plots."""
    print("=== Live Plot Example ===")
    
    # Create streaming data source
    rx_df = RxDataFrame()
    
    # Initialize with some data
    initial_data = pd.DataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=50, freq='S'),
        'value': np.random.randn(50).cumsum(),
        'volume': np.random.randint(100, 1000, 50)
    })
    rx_df.update(initial_data)
    
    # Create reactive plot
    plot = rx_df.plot(x='timestamp', y='value', kind='line', 
                      title='Live Streaming Data')
    
    # Show plot (in Jupyter notebook, use mode='notebook')
    plot.show(mode='browser')
    
    # Simulate streaming updates
    def stream_data():
        for i in range(20):
            time.sleep(1)
            new_point = pd.DataFrame({
                'timestamp': [pd.Timestamp.now()],
                'value': [rx_df.df['value'].iloc[-1] + np.random.randn()],
                'volume': [np.random.randint(100, 1000)]
            })
            rx_df.update(pd.concat([rx_df.df, new_point]).tail(100))
    
    # Run streaming in background
    stream_thread = threading.Thread(target=stream_data)
    stream_thread.daemon = True
    stream_thread.start()
    
    print("Plot is updating live! Check your browser.")
    

def dashboard_example():
    """Example: Multi-plot dashboard."""
    print("\n=== Dashboard Example ===")
    
    # Create multiple data sources
    # Temperature sensor
    temp_df = RxDataFrame({
        'time': pd.date_range('2024-01-01', periods=100, freq='min'),
        'temperature': 20 + np.random.randn(100).cumsum() * 0.5,
        'humidity': 60 + np.random.randn(100).cumsum() * 0.3
    })
    
    # Sales data
    sales_df = RxDataFrame({
        'time': pd.date_range('2024-01-01', periods=100, freq='H'),
        'revenue': 1000 + np.random.randn(100).cumsum() * 50,
        'orders': np.random.poisson(20, 100)
    })
    
    # Create dashboard
    dashboard = Dashboard(title="Operations Dashboard")
    
    # Add temperature plot
    dashboard.add_plot(
        temp_df, 
        plot_id='temperature',
        x='time', 
        y='temperature',
        kind='line',
        title='Temperature Monitor'
    )
    
    # Add humidity plot
    dashboard.add_plot(
        temp_df,
        plot_id='humidity',
        x='time',
        y='humidity', 
        kind='line',
        title='Humidity Monitor'
    )
    
    # Add revenue plot
    dashboard.add_plot(
        sales_df,
        plot_id='revenue',
        x='time',
        y='revenue',
        kind='line',
        title='Revenue Trend'
    )
    
    # Add orders histogram
    dashboard.add_plot(
        sales_df,
        plot_id='orders',
        x='time',
        y='orders',
        kind='bar',
        title='Orders per Hour'
    )
    
    # Launch dashboard
    dashboard.show(port=8050)
    
    # Simulate updates
    def update_data():
        for i in range(20):
            time.sleep(2)
            
            # Update temperature
            new_temp = pd.DataFrame({
                'time': [pd.Timestamp.now()],
                'temperature': [temp_df.df['temperature'].iloc[-1] + np.random.randn() * 0.5],
                'humidity': [temp_df.df['humidity'].iloc[-1] + np.random.randn() * 0.3]
            })
            temp_df.update(pd.concat([temp_df.df, new_temp]).tail(100))
            
            # Update sales
            new_sales = pd.DataFrame({
                'time': [pd.Timestamp.now()],
                'revenue': [sales_df.df['revenue'].iloc[-1] + np.random.randn() * 50],
                'orders': [np.random.poisson(20)]
            })
            sales_df.update(pd.concat([sales_df.df, new_sales]).tail(100))
    
    update_thread = threading.Thread(target=update_data)
    update_thread.daemon = True
    update_thread.start()
    
    print("Dashboard running at http://localhost:8050")
    print("Data updating every 2 seconds...")


def combined_analysis_plot():
    """Example: Combined analysis with multiple series."""
    print("\n=== Combined Analysis Plot ===")
    
    # Create data with multiple metrics
    dates = pd.date_range('2024-01-01', periods=100, freq='H')
    metrics_df = RxDataFrame({
        'timestamp': dates,
        'cpu_usage': 50 + np.random.randn(100).cumsum() * 2,
        'memory_usage': 60 + np.random.randn(100).cumsum() * 1.5,
        'disk_io': 30 + np.random.randn(100).cumsum() * 3
    })
    
    # Add derived metrics
    enhanced = metrics_df.map(lambda df: df.assign(
        cpu_memory_ratio=df['cpu_usage'] / df['memory_usage'],
        total_load=(df['cpu_usage'] + df['memory_usage'] + df['disk_io']) / 3
    ))
    
    # Create rolling averages
    smoothed = enhanced.rolling(window=5).mean()
    
    # Plot multiple series
    multi_plot = smoothed.plot(
        x='timestamp',
        y=['cpu_usage', 'memory_usage', 'disk_io'],
        kind='line',
        title='System Metrics Overview'
    )
    
    # Show plot
    multi_plot.show(mode='browser')
    
    print("Multi-series plot displayed!")


def api_visualization():
    """Example: Visualizing API data."""
    print("\n=== API Data Visualization ===")
    
    # Simulate API endpoint (in real usage, use actual API)
    # For demo, we'll use a mock function
    
    # Create reactive DataFrame from API
    # In real usage: rx_api = from_api('https://api.example.com/data', poll_interval=5)
    
    # For demo, create mock data
    rx_api = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=20, freq='5min'),
        'active_users': np.random.randint(100, 500, 20),
        'requests_per_sec': np.random.randint(10, 100, 20),
        'error_rate': np.random.uniform(0, 0.1, 20)
    })
    
    # Create derived metrics
    api_stats = rx_api.map(lambda df: df.assign(
        error_count=df['requests_per_sec'] * df['error_rate'],
        load_factor=df['active_users'] * df['requests_per_sec'] / 10000
    ))
    
    # Create alert on high error rate
    api_stats.alert(
        condition=lambda df: df['error_rate'].max() > 0.05,
        action=lambda df: print(f"⚠️  High error rate: {df['error_rate'].max():.1%}")
    )
    
    # Visualize
    error_plot = api_stats.plot(
        x='timestamp',
        y='error_rate',
        kind='line',
        title='API Error Rate Monitoring'
    )
    
    error_plot.show(mode='browser')
    
    print("API monitoring visualization active!")


if __name__ == "__main__":
    # Run examples
    live_plot_example()
    # dashboard_example()  # Uncomment to run dashboard
    combined_analysis_plot()
    api_visualization()
    
    # Keep script running for live updates
    print("\nPress Ctrl+C to exit...")
    try:
        time.sleep(30)
    except KeyboardInterrupt:
        print("\nExiting...")
