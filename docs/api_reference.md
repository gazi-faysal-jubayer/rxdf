# API Reference

This section provides detailed documentation for all rxdf classes, functions, and modules.

## Core Classes

### RxDataFrame

The main reactive DataFrame class that extends pandas functionality with reactivity.

```python
class RxDataFrame(Observable):
    """Reactive DataFrame with automatic update propagation."""
```

#### Constructor

```python
RxDataFrame(data=None, **kwargs)
```

**Parameters:**
- `data`: Input data (dict, list, pandas DataFrame, etc.)
- `**kwargs`: Additional arguments passed to pandas DataFrame

**Example:**
```python
# From dictionary
rx_df = RxDataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})

# From pandas DataFrame
df = pd.DataFrame({'x': [1, 2], 'y': [3, 4]})
rx_df = RxDataFrame(df)
```

#### Properties

- `df`: Get the underlying pandas DataFrame
- `shape`: Get the shape of the DataFrame  
- `columns`: Get column names
- `index`: Get index

#### Core Methods

##### update()
```python
update(new_data: Union[pd.DataFrame, Dict, List])
```
Update the DataFrame with new data, triggering reactive updates.

##### filter()
```python
filter(func: Callable[[pd.DataFrame], pd.Series]) -> RxDataFrame
```
Filter rows based on a condition function.

**Example:**
```python
filtered = rx_df.filter(lambda df: df['value'] > 10)
```

##### map()
```python
map(func: Callable[[pd.DataFrame], pd.DataFrame]) -> RxDataFrame
```
Apply a transformation function to the DataFrame.

**Example:**
```python
transformed = rx_df.map(lambda df: df.assign(doubled=df['value'] * 2))
```

##### groupby()
```python
groupby(by: Union[str, List[str]]) -> RxGroupBy
```
Group DataFrame by columns.

**Example:**
```python
grouped = rx_df.groupby('category').agg({'value': 'sum'})
```

##### rolling()
```python
rolling(window: int, **kwargs) -> RxRolling
```
Create rolling window operations.

**Example:**
```python
rolling_mean = rx_df.rolling(window=5).mean()
```

##### merge()
```python
merge(other: RxDataFrame, **kwargs) -> RxDataFrame
```
Merge with another RxDataFrame.

**Example:**
```python
merged = rx_df1.merge(rx_df2, on='id')
```

##### select()
```python
select(columns: List[str]) -> RxDataFrame
```
Select specific columns.

**Example:**
```python
selected = rx_df.select(['col1', 'col2'])
```

#### Event System

##### on_update()
```python
on_update(callback: Callable[[pd.DataFrame], None]) -> Subscription
```
Register a callback for data updates.

**Example:**
```python
def my_callback(df):
    print(f"Data updated: {len(df)} rows")

subscription = rx_df.on_update(my_callback)
```

##### alert()
```python
alert(condition: Callable[[pd.DataFrame], bool], 
      action: Callable[[pd.DataFrame], None]) -> None
```
Set up conditional alerts.

**Example:**
```python
rx_df.alert(
    condition=lambda df: df['value'].max() > 100,
    action=lambda df: print("High value detected!")
)
```

#### Visualization

##### plot()
```python
plot(x: str, y: Union[str, List[str]], kind: str = "line", **kwargs) -> ReactivePlot
```
Create reactive plots.

**Parameters:**
- `x`: Column name for x-axis
- `y`: Column name(s) for y-axis  
- `kind`: Plot type ("line", "scatter", "bar", "histogram")
- `**kwargs`: Additional Plotly arguments

**Example:**
```python
plot = rx_df.plot(x='timestamp', y='value', kind='line')
plot.show()
```

### RxSeries

Reactive Series with automatic update propagation.

```python
class RxSeries(Observable):
    """Reactive Series with automatic update propagation."""
```

#### Constructor

```python
RxSeries(data=None, parent=None, key=None, **kwargs)
```

#### Methods

Similar to RxDataFrame but for Series operations:
- `map()`: Apply function element-wise
- `filter()`: Filter elements based on condition
- Statistical methods: `mean()`, `std()`, `sum()`, `min()`, `max()`

## Data Sources

### CSV Sources

#### from_csv()
```python
from_csv(file_path: str, watch: bool = False, **kwargs) -> RxDataFrame
```
Create RxDataFrame from CSV file with optional live watching.

**Parameters:**
- `file_path`: Path to CSV file
- `watch`: If True, watch file for changes and auto-reload
- `**kwargs`: Arguments passed to pandas read_csv

**Example:**
```python
# Static load
rx_df = from_csv('data.csv')

# Live watching
rx_df = from_csv('live_data.csv', watch=True)
```

### SQL Sources

#### from_sql()
```python
from_sql(query: str, 
         connection: Union[str, Engine],
         poll_interval: Optional[float] = None,
         **kwargs) -> RxDataFrame
```
Create RxDataFrame from SQL query with optional live polling.

**Parameters:**
- `query`: SQL query to execute
- `connection`: Database connection string or SQLAlchemy engine
- `poll_interval`: If provided, poll database at this interval (seconds)
- `**kwargs`: Additional arguments passed to pandas read_sql

**Example:**
```python
rx_df = from_sql(
    query="SELECT * FROM sensors WHERE timestamp > NOW() - INTERVAL 1 HOUR",
    connection="postgresql://localhost/db",
    poll_interval=10
)
```

### API Sources

#### from_api()
```python
from_api(url: str,
         poll_interval: Optional[float] = 5.0,
         headers: Optional[Dict[str, str]] = None,
         params: Optional[Dict[str, Any]] = None,
         json_path: Optional[str] = None) -> RxDataFrame
```
Create RxDataFrame from API endpoint with live polling.

**Parameters:**
- `url`: API endpoint URL
- `poll_interval`: Poll interval in seconds
- `headers`: HTTP headers
- `params`: Query parameters
- `json_path`: Path to data in JSON response (e.g., "data.items")

**Example:**
```python
rx_df = from_api(
    url="https://api.example.com/data",
    poll_interval=5,
    json_path="data.results"
)
```

### IoT Sources

#### from_mqtt()
```python
from_mqtt(broker: str, port: int = 1883, topic: str = "#",
          username: Optional[str] = None,
          password: Optional[str] = None) -> RxDataFrame
```
Create RxDataFrame from MQTT broker.

**Example:**
```python
rx_df = from_mqtt(
    broker="mqtt.broker.com",
    topic="sensors/+/temperature",
    username="user",
    password="pass"
)
```

#### from_websocket()
```python
from_websocket(url: str, max_buffer: int = 1000) -> RxDataFrame
```
Create RxDataFrame from WebSocket stream.

**Example:**
```python
rx_df = from_websocket("ws://stream.example.com/data")
```

## Machine Learning

### ReactivePipeline

```python
class ReactivePipeline:
    """Complete ML pipeline with automatic retraining."""
```

#### Constructor

```python
ReactivePipeline(rx_df: RxDataFrame)
```

#### Methods

##### train_model()
```python
train_model(model, features: List[str], target: str,
            retrain_threshold: Optional[int] = 100) -> ReactiveModel
```
Create and train a reactive model.

**Parameters:**
- `model`: Scikit-learn compatible model
- `features`: Feature column names
- `target`: Target column name  
- `retrain_threshold`: Samples before retraining

**Example:**
```python
from sklearn.linear_model import LinearRegression

model = pipeline.train_model(
    model=LinearRegression(),
    features=['feature1', 'feature2'],
    target='target',
    retrain_threshold=100
)
```

##### predict()
```python
predict(model_name: str) -> RxDataFrame
```
Create reactive predictions.

##### anomaly_detection()
```python
anomaly_detection(model_name: str, threshold: float = 3.0) -> RxDataFrame
```
Create anomaly detection based on prediction errors.

### ModelMonitor

```python
class ModelMonitor:
    """Monitor model performance and detect drift."""
```

#### Methods

##### log_prediction()
```python
log_prediction(features: pd.Series, prediction: Any, actual: Optional[Any] = None)
```
Log a prediction for monitoring.

##### check_drift()
```python
check_drift() -> Dict[str, float]
```
Check for feature drift and return drift scores.

## Visualization

### Dashboard

```python
class Dashboard:
    """Reactive dashboard with multiple plots."""
```

#### Constructor

```python
Dashboard(title: str = "Reactive Dashboard", refresh_interval: int = 1000)
```

#### Methods

##### add_plot()
```python
add_plot(rx_df: RxDataFrame, plot_id: str, x: str, y: str, kind: str = "line")
```
Add a plot to the dashboard.

##### show()
```python
show(port: int = 8050, debug: bool = False)
```
Launch the dashboard.

**Example:**
```python
dashboard = Dashboard(title="Sensor Monitor")
dashboard.add_plot(rx_df, 'temp', x='time', y='temperature')
dashboard.show(port=8050)
```

## Operators

### Transform Operators

#### window()
```python
window(rx_df: RxDataFrame, size: int, slide: Optional[int] = None) -> RxDataFrame
```
Create sliding windows of data.

#### buffer()
```python
buffer(rx_df: RxDataFrame, size: int) -> RxDataFrame
```
Buffer data into chunks.

#### debounce()
```python
debounce(rx_df: RxDataFrame, delay: float) -> RxDataFrame
```
Debounce updates - only emit after delay of no changes.

#### throttle()
```python
throttle(rx_df: RxDataFrame, interval: float) -> RxDataFrame
```
Throttle updates - limit emission rate.

#### distinct()
```python
distinct(rx_df: RxDataFrame, columns: Optional[List[str]] = None) -> RxDataFrame
```
Keep only distinct rows.

#### take()
```python
take(rx_df: RxDataFrame, count: int) -> RxDataFrame
```
Take first n rows.

#### skip()
```python
skip(rx_df: RxDataFrame, count: int) -> RxDataFrame
```
Skip first n rows.

#### sample()
```python
sample(rx_df: RxDataFrame, rate: float = 0.1, n: Optional[int] = None) -> RxDataFrame
```
Sample data at specified rate or count.

### Combinator Operators

#### combine_latest()
```python
combine_latest(*rx_dfs: RxDataFrame) -> RxDataFrame
```
Combine latest values from multiple RxDataFrames.

#### zip_frames()
```python
zip_frames(*rx_dfs: RxDataFrame, how: str = 'inner') -> RxDataFrame
```
Zip multiple RxDataFrames together by index.

#### concat()
```python
concat(*rx_dfs: RxDataFrame, axis: int = 0) -> RxDataFrame
```
Concatenate multiple RxDataFrames.

## Exceptions

### RxDataFrameError
Base exception for rxdf-related errors.

### ValidationError
Raised when data validation fails.

### ConnectionError
Raised when data source connection fails.

## Utilities

### Subscription
Represents a subscription to an observable.

```python
class Subscription:
    def unsubscribe(self) -> None
```

Unsubscribe from updates.

## Type Hints

rxdf provides comprehensive type hints for better IDE support:

```python
from typing import Union, List, Optional, Callable, Dict, Any
from pandas import DataFrame, Series
from rxdf.types import (
    DataFrameTransform,
    FilterFunction,
    AggregateFunction,
    UpdateCallback,
    AlertCondition,
    AlertAction
)
```
