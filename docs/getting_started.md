# Getting Started with rxdf

## What is rxdf?

**rxdf** is a Python library that brings reactive programming concepts to data science. It provides Reactive DataFrames that automatically propagate changes through your data pipeline, enabling real-time analytics, live visualizations, and streaming machine learning.

## Core Concepts

### Reactive Programming

Reactive programming is a programming paradigm oriented around data flows and the propagation of change. In rxdf, when you update a data source, all dependent computations update automatically.

```python
# Traditional approach - manual updates required
df1 = process_data(df)
df2 = filter_data(df1)
df3 = aggregate_data(df2)

# When df changes, you need to manually recompute df1, df2, df3

# Reactive approach - automatic propagation
rx_df = RxDataFrame(df)
rx_df1 = rx_df.map(process_data)
rx_df2 = rx_df1.filter(filter_condition)
rx_df3 = rx_df2.groupby('col').agg({'value': 'sum'})

# When rx_df updates, rx_df1, rx_df2, rx_df3 update automatically!
```

### RxDataFrame

The `RxDataFrame` is the core data structure in rxdf. It behaves like a pandas DataFrame but with reactive capabilities:

- **Automatic Updates**: When source data changes, all derived DataFrames update
- **Lazy Evaluation**: Computations are only performed when needed
- **Event System**: Subscribe to changes and set up alerts
- **Pipeline Composition**: Chain operations that maintain reactivity

## Installation

Install rxdf with pip:

```bash
pip install rxdf
```

For additional features:

```bash
# Machine learning support
pip install rxdf[ml]

# IoT/MQTT support  
pip install rxdf[iot]

# Development tools
pip install rxdf[dev]

# All features
pip install rxdf[ml,iot,dev]
```

## Your First Reactive DataFrame

Let's create a simple reactive pipeline:

```python
import pandas as pd
from rxdf import RxDataFrame

# Create initial data
data = {
    'timestamp': pd.date_range('2024-01-01', periods=10, freq='H'),
    'temperature': [20, 21, 19, 23, 25, 24, 22, 20, 18, 19],
    'humidity': [45, 47, 43, 52, 55, 53, 48, 45, 42, 44]
}

# Create reactive DataFrame
rx_df = RxDataFrame(data)

print("Initial data:")
print(rx_df.head())
```

### Adding Reactive Operations

```python
# Filter for high temperatures
hot_periods = rx_df.filter(lambda df: df['temperature'] > 22)

# Calculate rolling averages
rolling_temp = rx_df.rolling(window=3).mean()

# Add derived columns
enhanced = rx_df.map(lambda df: df.assign(
    heat_index=df['temperature'] + df['humidity'] * 0.1,
    comfort_level=df['temperature'].apply(lambda x: 'comfortable' if 18 <= x <= 24 else 'uncomfortable')
))

print("Hot periods:")
print(hot_periods.df)
```

### Setting Up Events

```python
# Subscribe to updates
def on_temperature_update(df):
    avg_temp = df['temperature'].mean()
    print(f"Average temperature: {avg_temp:.1f}°C")

subscription = rx_df.on_update(on_temperature_update)

# Set up alerts
rx_df.alert(
    condition=lambda df: df['temperature'].max() > 25,
    action=lambda df: print("⚠️ High temperature alert!")
)
```

### Updating Data

```python
# Add new data - all derived DataFrames update automatically
new_data = pd.DataFrame({
    'timestamp': pd.date_range('2024-01-01 10:00', periods=5, freq='H'),
    'temperature': [26, 27, 28, 25, 24],
    'humidity': [58, 60, 62, 55, 52]
})

# This triggers updates throughout the pipeline
rx_df.update(pd.concat([rx_df.df, new_data]))

print("\nAfter update:")
print(f"Hot periods now has {len(hot_periods.df)} rows")
```

## Live Data Sources

rxdf provides built-in connectors for various data sources:

### CSV File Watching

```python
from rxdf import from_csv

# Watch a CSV file for changes
rx_csv = from_csv('data.csv', watch=True)

# Process updates automatically
processed = rx_csv.map(lambda df: df.dropna())
```

### SQL Database Polling

```python
from rxdf import from_sql

# Poll database every 10 seconds
rx_sql = from_sql(
    query="SELECT * FROM sensor_data WHERE timestamp > NOW() - INTERVAL 1 HOUR",
    connection="postgresql://user:pass@localhost/db",
    poll_interval=10
)
```

### API Endpoints

```python
from rxdf import from_api

# Poll REST API
rx_api = from_api(
    url="https://api.example.com/data",
    poll_interval=5,
    json_path="data.items"  # Extract nested data
)
```

### IoT Sources

```python
from rxdf import from_mqtt, from_websocket

# MQTT broker
rx_mqtt = from_mqtt(
    broker="mqtt.broker.com",
    topic="sensors/+/temperature"
)

# WebSocket stream
rx_ws = from_websocket("ws://stream.example.com/data")
```

## Visualization

Create live-updating visualizations:

```python
# Create a reactive plot
plot = rx_df.plot(x='timestamp', y='temperature', kind='line')
plot.show(mode='browser')

# Multi-plot dashboard
from rxdf import Dashboard

dashboard = Dashboard(title="Sensor Monitor")
dashboard.add_plot(rx_df, 'temp', x='timestamp', y='temperature')
dashboard.add_plot(rx_df, 'humidity', x='timestamp', y='humidity')
dashboard.show(port=8050)
```

## Machine Learning

Build reactive ML pipelines:

```python
from rxdf.ml import ReactivePipeline
from sklearn.linear_model import LinearRegression

# Create ML pipeline
pipeline = ReactivePipeline(rx_df)

# Train model with auto-retraining
model = pipeline.train_model(
    model=LinearRegression(),
    features=['humidity', 'hour'],
    target='temperature',
    retrain_threshold=50  # Retrain every 50 new samples
)

# Create predictions that update automatically
predictions = pipeline.predict('temp_model')
```

## Next Steps

- Explore the [API Reference](api_reference.md) for detailed documentation
- Check out [Examples](examples.md) for real-world use cases
- Learn about [Advanced Topics](advanced_topics.md) for optimization and scaling
- Read about [Contributing](contributing.md) to help improve rxdf

## Common Patterns

### Data Preprocessing Pipeline

```python
# Create a reusable preprocessing pipeline
def preprocess_sensor_data(df):
    return (df
        .pipe(lambda x: x.dropna())
        .pipe(lambda x: x[x['temperature'] > -50])  # Remove invalid readings
        .assign(
            timestamp=lambda x: pd.to_datetime(x['timestamp']),
            temp_fahrenheit=lambda x: x['temperature'] * 9/5 + 32
        )
        .sort_values('timestamp')
    )

# Apply to reactive DataFrame
clean_data = rx_df.map(preprocess_sensor_data)
```

### Real-time Aggregation

```python
# Calculate statistics over sliding windows
hourly_stats = (rx_df
    .map(lambda df: df.set_index('timestamp'))
    .groupby(pd.Grouper(freq='1H'))
    .agg({
        'temperature': ['mean', 'min', 'max', 'std'],
        'humidity': ['mean', 'min', 'max']
    }))
```

### Anomaly Detection

```python
# Simple threshold-based anomaly detection
def detect_anomalies(df):
    temp_mean = df['temperature'].mean()
    temp_std = df['temperature'].std()
    threshold = 3 * temp_std
    
    return df.assign(
        is_anomaly=abs(df['temperature'] - temp_mean) > threshold
    )

anomalies = rx_df.map(detect_anomalies)

# Alert on anomalies
anomalies.alert(
    condition=lambda df: df['is_anomaly'].any(),
    action=lambda df: print(f"Anomaly detected: {df[df['is_anomaly']]['temperature'].values}")
)
```

You're now ready to build reactive data applications with rxdf! 🚀
