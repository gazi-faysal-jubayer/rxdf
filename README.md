# 📊 rxdf: Reactive DataFrames for Python

[![Python 3.8+](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**rxdf** brings reactive programming to data science in Python. It provides **Reactive DataFrames** that automatically propagate changes through your data pipeline, enabling real-time analytics, live visualizations, and streaming machine learning.

## 🚀 Key Features

- **🔄 Reactive DataFrames**: DataFrames that automatically update when source data changes
- **📡 Live Data Sources**: Built-in connectors for CSV watching, SQL polling, APIs, MQTT, and WebSockets
- **⚡ Reactive Operators**: Familiar pandas-like operations that maintain reactivity
- **📈 Live Visualizations**: Auto-updating plots with Plotly integration
- **🤖 ML Pipelines**: Automatic model retraining and anomaly detection
- **🎯 Event System**: Callbacks and alerts for data-driven automation
- **🏃 High Performance**: Lazy evaluation and delta updates for efficiency

## 📦 Installation

```bash
pip install rxdf
```

For additional features:
```bash
pip install rxdf[ml]      # Machine learning support
pip install rxdf[iot]     # IoT/MQTT support
pip install rxdf[dev]     # Development tools
```

## 🎯 Quick Start

```python
from rxdf import RxDataFrame

# Create a reactive DataFrame
rx_df = RxDataFrame({
    'timestamp': pd.date_range('2024-01-01', periods=5, freq='H'),
    'temperature': [20, 21, 23, 22, 24],
    'humidity': [45, 47, 52, 48, 46]
})

# Create reactive transformations
hot_hours = rx_df.filter(lambda df: df['temperature'] > 22)
stats = rx_df.rolling(window=3).mean()

# Set up alerts
rx_df.alert(
    condition=lambda df: df['temperature'].max() > 25,
    action=lambda df: print(f"🔥 High temperature: {df['temperature'].max()}°C")
)

# Updates propagate automatically!
rx_df.update(new_data)  # hot_hours and stats update automatically
```

## 📊 Core Concepts

### Reactive DataFrames

RxDataFrame extends pandas DataFrame with reactivity:

```python
# Chain reactive operations
result = (rx_df
    .filter(lambda df: df['value'] > 0)
    .map(lambda df: df.assign(squared=df['value']**2))
    .groupby('category')
    .agg({'squared': 'sum'}))

# Updates flow through the pipeline automatically
rx_df.update(new_data)  # result updates automatically
```

### Live Data Sources

Connect to various data sources with automatic updates:

```python
# Watch CSV files for changes
rx_csv = from_csv('data.csv', watch=True)

# Poll SQL databases
rx_sql = from_sql(
    query="SELECT * FROM sensors", 
    connection="postgresql://localhost/db",
    poll_interval=5  # seconds
)

# Stream from APIs
rx_api = from_api(
    url="https://api.example.com/data",
    poll_interval=10,
    json_path="data.items"
)

# Connect to MQTT brokers
rx_mqtt = from_mqtt(
    broker="mqtt.broker.com",
    topic="sensors/+/temperature"
)
```

### Reactive Operators

All operators maintain reactivity:

- **Filter**: `rx_df.filter(lambda df: df['value'] > 100)`
- **Map**: `rx_df.map(lambda df: df.assign(new_col=df['col'] * 2))`
- **GroupBy**: `rx_df.groupby('category').agg({'value': 'mean'})`
- **Rolling**: `rx_df.rolling(window=10).mean()`
- **Merge**: `rx_df1.merge(rx_df2, on='id')`
- **Select**: `rx_df.select(['col1', 'col2'])`

### Event System

React to data changes:

```python
# Subscribe to updates
def on_update(df):
    print(f"Data updated: {len(df)} rows")

subscription = rx_df.on_update(on_update)

# Set up conditional alerts
rx_df.alert(
    condition=lambda df: df['errors'].sum() > 10,
    action=lambda df: send_notification("High error rate!")
)
```

## 📈 Live Visualization

Create auto-updating visualizations:

```python
# Single plot
plot = rx_df.plot(x='timestamp', y='value', kind='line')
plot.show(mode='browser')

# Multi-plot dashboard
from rxdf import Dashboard

dashboard = Dashboard(title="Real-time Analytics")
dashboard.add_plot(rx_df1, 'plot1', x='time', y='metric1')
dashboard.add_plot(rx_df2, 'plot2', x='time', y='metric2')
dashboard.show(port=8050)
```

## 🤖 Machine Learning Pipelines

Build reactive ML pipelines with automatic retraining:

```python
from rxdf.ml import ReactivePipeline
from sklearn.linear_model import LinearRegression

# Create pipeline
pipeline = ReactivePipeline(rx_df)

# Add preprocessing
pipeline.add_preprocessor(lambda df: df.fillna(0))

# Train model with auto-retraining
model = pipeline.train_model(
    model=LinearRegression(),
    features=['feature1', 'feature2'],
    target='target',
    retrain_threshold=100  # Retrain every 100 new samples
)

# Create reactive predictions
predictions = pipeline.predict('model_name')

# Anomaly detection
anomalies = pipeline.anomaly_detection('model_name', threshold=3.0)
```

## 🏭 Real-World Examples

### IoT Sensor Monitoring

```python
# Connect to sensors
sensors = from_mqtt(broker="iot.broker.com", topic="sensors/+/data")

# Process and aggregate
stats = (sensors
    .map(lambda df: df.assign(timestamp=pd.to_datetime(df['timestamp'])))
    .groupby(['sensor_id', pd.Grouper(key='timestamp', freq='5min')])
    .agg({'temperature': 'mean', 'humidity': 'mean'}))

# Alert on anomalies
stats.alert(
    condition=lambda df: (df['temperature'] > 30).any(),
    action=lambda df: trigger_cooling_system()
)
```

### Financial Data Streaming

```python
# Stream market data
market = from_api("https://api.market.com/live", poll_interval=1)

# Calculate indicators
indicators = market.map(lambda df: df.assign(
    sma_20=df['price'].rolling(20).mean(),
    rsi=calculate_rsi(df['price'])
))

# Trading signals
indicators.alert(
    condition=lambda df: df['rsi'].iloc[-1] < 30,
    action=lambda df: execute_buy_order()
)
```

## 🔧 Advanced Features

### Delta Updates
Only process changed data for efficiency:

```python
rx_df = RxDataFrame(large_dataset, enable_deltas=True)
# Only new/changed rows are processed in downstream operations
```

### Lazy Evaluation
Computations only run when needed:

```python
# Pipeline is defined but not executed
result = rx_df.filter(...).map(...).groupby(...).agg(...)

# Computation happens only when accessing data
print(result.df)  # Triggers computation
```

### Async Operations
Non-blocking updates for better performance:

```python
# Async data sources
async_df = from_api(url, async=True)

# Async event handlers
@rx_df.on_update_async
async def async_handler(df):
    await async_operation(df)
```

## 📚 Documentation

For detailed documentation, visit [gazi-faysal-jubayer.github.io/rxdf](https://gazi-faysal-jubayer.github.io/rxdf)

## 🧪 Testing

Run the test suite:

```bash
pytest tests/
```

## 🤝 Contributing

We welcome contributions! Please see our [Contributing Guide](CONTRIBUTING.md) for details.

## 📄 License

rxdf is released under the MIT License. See [LICENSE](LICENSE) for details.

## 🙏 Acknowledgments

rxdf is inspired by:
- [ReactiveX](http://reactivex.io/) and reactive programming principles
- [pandas](https://pandas.pydata.org/) for its excellent DataFrame API
- Modern streaming architectures and real-time analytics needs

---

**rxdf** - Bringing reactive programming to data science in Python 🚀