# Examples

This section provides comprehensive examples of using rxdf for various real-world scenarios.

## Basic Usage Examples

### Simple Reactive Pipeline

```python
import pandas as pd
from rxdf import RxDataFrame

# Create sample data
data = {
    'timestamp': pd.date_range('2024-01-01', periods=100, freq='5min'),
    'temperature': 20 + np.random.randn(100).cumsum() * 0.5,
    'humidity': 50 + np.random.randn(100).cumsum() * 0.3,
    'pressure': 1013 + np.random.randn(100).cumsum() * 0.1
}

# Create reactive DataFrame
rx_df = RxDataFrame(data)

# Chain reactive operations
processed = (rx_df
    .filter(lambda df: df['temperature'] > 20)
    .map(lambda df: df.assign(
        comfort_index=df['temperature'] * 0.5 + df['humidity'] * 0.3,
        temp_celsius=df['temperature'],
        temp_fahrenheit=df['temperature'] * 9/5 + 32
    ))
    .rolling(window=5).mean())

# Set up monitoring
def monitor_conditions(df):
    avg_temp = df['temperature'].mean()
    max_humidity = df['humidity'].max()
    print(f"Avg temp: {avg_temp:.1f}°C, Max humidity: {max_humidity:.1f}%")

processed.on_update(monitor_conditions)

# Add alert for extreme conditions
processed.alert(
    condition=lambda df: df['comfort_index'].max() > 50,
    action=lambda df: print("⚠️ Uncomfortable conditions detected!")
)
```

### Data Aggregation Pipeline

```python
# Sales data example
sales_data = pd.DataFrame({
    'timestamp': pd.date_range('2024-01-01', periods=1000, freq='1min'),
    'product': np.random.choice(['A', 'B', 'C', 'D'], 1000),
    'customer_id': np.random.randint(1, 100, 1000),
    'amount': np.random.uniform(10, 500, 1000),
    'quantity': np.random.randint(1, 10, 1000)
})

rx_sales = RxDataFrame(sales_data)

# Real-time analytics
hourly_revenue = (rx_sales
    .map(lambda df: df.assign(hour=df['timestamp'].dt.hour))
    .groupby(['hour', 'product'])
    .agg({
        'amount': ['sum', 'mean', 'count'],
        'quantity': 'sum'
    }))

# Top customers by hour
top_customers = (rx_sales
    .map(lambda df: df.assign(hour=df['timestamp'].dt.hour))
    .groupby(['hour', 'customer_id'])
    .agg({'amount': 'sum'})
    .filter(lambda df: df['amount'] > df['amount'].quantile(0.9)))

# Performance monitoring
def sales_performance(df):
    total_revenue = df['amount'].sum()
    avg_order = df['amount'].mean()
    print(f"Total revenue: ${total_revenue:.2f}, Avg order: ${avg_order:.2f}")

rx_sales.on_update(sales_performance)
```

## Live Data Sources

### CSV File Monitoring

```python
from rxdf import from_csv
import time
import threading

# Watch a CSV file for changes
rx_csv = from_csv('sensor_readings.csv', watch=True)

# Process incoming data
clean_data = rx_csv.map(lambda df: df.dropna().reset_index(drop=True))

# Calculate running statistics
stats = clean_data.map(lambda df: pd.DataFrame({
    'timestamp': [pd.Timestamp.now()],
    'row_count': [len(df)],
    'avg_temperature': [df['temperature'].mean()],
    'max_humidity': [df['humidity'].max()],
    'data_quality': [1 - df.isnull().sum().sum() / df.size]
}))

# Monitor data quality
stats.alert(
    condition=lambda df: df['data_quality'].iloc[-1] < 0.95,
    action=lambda df: print("⚠️ Data quality issue detected!")
)

# Simulate file updates (in practice, this would be external)
def simulate_file_updates():
    for i in range(10):
        time.sleep(5)
        # In reality, external process would update the CSV
        new_data = pd.DataFrame({
            'timestamp': [pd.Timestamp.now()],
            'temperature': [20 + np.random.randn()],
            'humidity': [50 + np.random.randn() * 5]
        })
        # Append to file to trigger update
```

### Database Polling

```python
from rxdf import from_sql
import sqlalchemy

# Database connection
engine = sqlalchemy.create_engine('postgresql://user:pass@localhost/sensors')

# Poll for new sensor readings
rx_db = from_sql(
    query="""
    SELECT sensor_id, timestamp, temperature, humidity 
    FROM sensor_readings 
    WHERE timestamp > NOW() - INTERVAL '1 hour'
    ORDER BY timestamp DESC
    """,
    connection=engine,
    poll_interval=30  # Check every 30 seconds
)

# Process sensor data by location
by_sensor = rx_db.groupby('sensor_id').agg({
    'temperature': ['mean', 'min', 'max'],
    'humidity': ['mean', 'min', 'max']
})

# Detect sensor failures
sensor_health = rx_db.map(lambda df: df.assign(
    last_reading=df.groupby('sensor_id')['timestamp'].transform('max'),
    time_since_last=pd.Timestamp.now() - df.groupby('sensor_id')['timestamp'].transform('max')
))

# Alert on sensor failures
sensor_health.alert(
    condition=lambda df: (df['time_since_last'] > pd.Timedelta(minutes=10)).any(),
    action=lambda df: print("⚠️ Sensor failure detected!")
)
```

### API Data Streaming

```python
from rxdf import from_api

# Stock market data
rx_stocks = from_api(
    url="https://api.example.com/stocks/live",
    poll_interval=5,
    headers={"Authorization": "Bearer YOUR_TOKEN"},
    json_path="data.quotes"
)

# Calculate technical indicators
indicators = rx_stocks.map(lambda df: df.assign(
    sma_5=df.groupby('symbol')['price'].transform(lambda x: x.rolling(5).mean()),
    sma_20=df.groupby('symbol')['price'].transform(lambda x: x.rolling(20).mean()),
    rsi=df.groupby('symbol')['price'].transform(calculate_rsi),
    volume_ma=df.groupby('symbol')['volume'].transform(lambda x: x.rolling(10).mean())
))

# Trading signals
signals = indicators.map(lambda df: df.assign(
    signal=np.where(
        (df['sma_5'] > df['sma_20']) & (df['rsi'] < 30), 'BUY',
        np.where((df['sma_5'] < df['sma_20']) & (df['rsi'] > 70), 'SELL', 'HOLD')
    )
))

# Alert on trading opportunities
signals.alert(
    condition=lambda df: (df['signal'] != 'HOLD').any(),
    action=lambda df: execute_trades(df[df['signal'] != 'HOLD'])
)
```

## IoT and Real-time Monitoring

### Smart Home Monitoring

```python
from rxdf import from_mqtt, Dashboard

# Connect to home IoT network
home_sensors = from_mqtt(
    broker="home.local",
    topic="home/+/sensors",
    username="homeuser",
    password="password"
)

# Parse and structure IoT data
structured_data = home_sensors.map(lambda df: df.assign(
    room=df['topic'].str.split('/').str[1],
    sensor_type=df['topic'].str.split('/').str[2],
    timestamp=pd.to_datetime(df['timestamp']),
    value=pd.to_numeric(df['payload'], errors='coerce')
))

# Separate by sensor type
temperature_data = structured_data.filter(
    lambda df: df['sensor_type'] == 'temperature'
).select(['timestamp', 'room', 'value'])

humidity_data = structured_data.filter(
    lambda df: df['sensor_type'] == 'humidity'
).select(['timestamp', 'room', 'value'])

motion_data = structured_data.filter(
    lambda df: df['sensor_type'] == 'motion'
).select(['timestamp', 'room', 'value'])

# Home automation rules
def automation_controller(df):
    # Turn on heating if temperature below 18°C
    cold_rooms = df[df['value'] < 18]['room'].unique()
    for room in cold_rooms:
        send_command(f"heating/{room}/on")
    
    # Turn off lights in empty rooms
    empty_rooms = motion_data.df[motion_data.df['value'] == 0]['room'].unique()
    for room in empty_rooms:
        send_command(f"lights/{room}/off")

temperature_data.on_update(automation_controller)

# Create dashboard
dashboard = Dashboard(title="Smart Home Monitor")
dashboard.add_plot(temperature_data, 'temp', x='timestamp', y='value', title='Temperature by Room')
dashboard.add_plot(humidity_data, 'humidity', x='timestamp', y='value', title='Humidity by Room')
dashboard.show(port=8050)
```

### Industrial Equipment Monitoring

```python
from rxdf.ml import ReactivePipeline, ModelMonitor
from sklearn.ensemble import IsolationForest

# Equipment sensor data
equipment_data = from_mqtt(
    broker="factory.local", 
    topic="equipment/+/sensors"
)

# Feature engineering for predictive maintenance
features = equipment_data.map(lambda df: df.assign(
    vibration_rms=df['vibration'].rolling(10).apply(lambda x: np.sqrt(np.mean(x**2))),
    temperature_trend=df['temperature'].diff().rolling(5).mean(),
    pressure_variance=df['pressure'].rolling(20).var(),
    operating_hours=df['timestamp'].diff().dt.seconds.cumsum() / 3600,
    efficiency=df['output'] / df['power_consumption']
))

# Predictive maintenance pipeline
ml_pipeline = ReactivePipeline(features)

# Anomaly detection model
anomaly_model = ml_pipeline.train_model(
    model=IsolationForest(contamination=0.05),
    features=['vibration_rms', 'temperature_trend', 'pressure_variance', 'efficiency'],
    target=None,  # Unsupervised
    retrain_threshold=100
)

# Predict equipment health
health_scores = ml_pipeline.anomaly_detection('anomaly_model', threshold=2.0)

# Maintenance scheduling
def schedule_maintenance(df):
    unhealthy = df[df['anomaly_model_anomaly'] == True]
    for _, equipment in unhealthy.iterrows():
        schedule_maintenance_task(
            equipment_id=equipment['equipment_id'],
            priority='HIGH' if equipment['anomaly_score'] < -2 else 'MEDIUM',
            estimated_time=equipment['timestamp'] + pd.Timedelta(days=1)
        )

health_scores.alert(
    condition=lambda df: df['anomaly_model_anomaly'].any(),
    action=schedule_maintenance
)
```

## Machine Learning Pipelines

### Real-time Fraud Detection

```python
from rxdf import from_api
from rxdf.ml import ReactivePipeline
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler

# Transaction stream
transactions = from_api(
    url="https://api.bank.com/transactions/live",
    poll_interval=1,
    headers={"Authorization": "Bearer TOKEN"}
)

# Feature engineering
def engineer_fraud_features(df):
    # Add time-based features
    df['hour'] = df['timestamp'].dt.hour
    df['day_of_week'] = df['timestamp'].dt.dayofweek
    df['is_weekend'] = df['day_of_week'].isin([5, 6])
    
    # Add customer behavior features
    df['amount_zscore'] = df.groupby('customer_id')['amount'].transform(
        lambda x: (x - x.mean()) / x.std()
    )
    df['freq_merchant'] = df.groupby(['customer_id', 'merchant_id']).cumcount()
    df['time_since_last'] = df.groupby('customer_id')['timestamp'].diff().dt.seconds
    
    # Geographic features
    df['distance_from_home'] = calculate_distance(df['lat'], df['lon'], df['home_lat'], df['home_lon'])
    
    return df

fraud_features = transactions.map(engineer_fraud_features)

# ML pipeline for fraud detection
ml_pipeline = ReactivePipeline(fraud_features)

# Add preprocessing
def preprocess_for_ml(df):
    # Handle missing values
    df = df.fillna(0)
    
    # Encode categories
    df = pd.get_dummies(df, columns=['merchant_category'], prefix='cat')
    
    # Scale numerical features
    scaler = StandardScaler()
    numeric_cols = ['amount', 'amount_zscore', 'distance_from_home']
    df[numeric_cols] = scaler.fit_transform(df[numeric_cols])
    
    return df

ml_pipeline.add_preprocessor(preprocess_for_ml)

# Train fraud detection model
fraud_model = ml_pipeline.train_model(
    model=RandomForestClassifier(n_estimators=100),
    features=['amount', 'hour', 'day_of_week', 'amount_zscore', 'distance_from_home'],
    target='is_fraud',
    retrain_threshold=1000
)

# Real-time fraud scoring
fraud_scores = ml_pipeline.predict('fraud_model')

# Fraud alerts and actions
def fraud_alert(df):
    high_risk = df[df['fraud_model_prediction'] > 0.8]
    for _, transaction in high_risk.iterrows():
        # Block transaction
        block_transaction(transaction['transaction_id'])
        
        # Send alert
        send_fraud_alert(
            customer_id=transaction['customer_id'],
            amount=transaction['amount'],
            risk_score=transaction['fraud_model_prediction']
        )

fraud_scores.alert(
    condition=lambda df: (df['fraud_model_prediction'] > 0.8).any(),
    action=fraud_alert
)
```

### Demand Forecasting

```python
from sklearn.linear_model import LinearRegression
from sklearn.ensemble import GradientBoostingRegressor

# Sales and inventory data
sales_stream = from_sql(
    query="SELECT * FROM sales WHERE date >= CURRENT_DATE - INTERVAL '30 days'",
    connection=db_engine,
    poll_interval=3600  # Hourly updates
)

# Feature engineering for demand forecasting
def create_demand_features(df):
    # Time features
    df['year'] = df['date'].dt.year
    df['month'] = df['date'].dt.month
    df['day'] = df['date'].dt.day
    df['dayofweek'] = df['date'].dt.dayofweek
    df['quarter'] = df['date'].dt.quarter
    
    # Lag features
    for lag in [1, 7, 14, 30]:
        df[f'sales_lag_{lag}'] = df.groupby('product_id')['quantity'].shift(lag)
    
    # Rolling features
    for window in [7, 14, 30]:
        df[f'sales_ma_{window}'] = df.groupby('product_id')['quantity'].rolling(window).mean()
        df[f'sales_std_{window}'] = df.groupby('product_id')['quantity'].rolling(window).std()
    
    # Seasonal decomposition
    df['trend'] = df.groupby('product_id')['quantity'].transform(
        lambda x: x.rolling(30, center=True).mean()
    )
    
    return df.dropna()

demand_features = sales_stream.map(create_demand_features)

# Demand forecasting pipeline
forecast_pipeline = ReactivePipeline(demand_features)

# Multiple models for ensemble
linear_model = forecast_pipeline.train_model(
    model=LinearRegression(),
    features=['month', 'dayofweek', 'sales_lag_7', 'sales_ma_14'],
    target='quantity',
    retrain_threshold=500
)

gb_model = forecast_pipeline.train_model(
    model=GradientBoostingRegressor(),
    features=['month', 'dayofweek', 'sales_lag_1', 'sales_lag_7', 'sales_ma_7', 'trend'],
    target='quantity',
    retrain_threshold=500
)

# Ensemble predictions
linear_pred = forecast_pipeline.predict('linear_model')
gb_pred = forecast_pipeline.predict('gb_model')

# Combine predictions
ensemble_forecast = linear_pred.merge(gb_pred).map(lambda df: df.assign(
    ensemble_prediction=(df['linear_model_prediction'] * 0.3 + 
                        df['gb_model_prediction'] * 0.7),
    forecast_error=abs(df['ensemble_prediction'] - df['quantity']),
    forecast_accuracy=1 - (df['forecast_error'] / df['quantity'])
))

# Inventory management
def update_inventory(df):
    for _, row in df.iterrows():
        predicted_demand = row['ensemble_prediction']
        current_stock = get_current_stock(row['product_id'])
        
        # Reorder if stock will be insufficient
        if current_stock < predicted_demand * 1.5:  # Safety factor
            reorder_quantity = predicted_demand * 2 - current_stock
            create_purchase_order(row['product_id'], reorder_quantity)

ensemble_forecast.on_update(update_inventory)
```

## Advanced Visualization

### Real-time Dashboard

```python
from rxdf import Dashboard
import plotly.graph_objects as go

# Multiple data sources
sensor_data = from_mqtt(broker="sensors.local", topic="sensors/+")
sales_data = from_api(url="https://api.shop.com/sales/live", poll_interval=10)
server_metrics = from_api(url="https://api.monitor.com/metrics", poll_interval=5)

# Process data streams
temperature_trend = sensor_data.filter(
    lambda df: df['sensor_type'] == 'temperature'
).rolling(window=10).mean()

sales_hourly = sales_data.map(lambda df: df.assign(
    hour=df['timestamp'].dt.floor('H')
)).groupby('hour').agg({'amount': 'sum', 'orders': 'count'})

server_health = server_metrics.map(lambda df: df.assign(
    cpu_avg=df['cpu_usage'].rolling(5).mean(),
    memory_avg=df['memory_usage'].rolling(5).mean(),
    health_score=100 - (df['cpu_usage'] + df['memory_usage']) / 2
))

# Create comprehensive dashboard
dashboard = Dashboard(title="Operations Dashboard", refresh_interval=2000)

# Environmental monitoring
dashboard.add_plot(
    temperature_trend, 'temperature',
    x='timestamp', y='temperature',
    kind='line', title='Temperature Monitoring'
)

# Business metrics
dashboard.add_plot(
    sales_hourly, 'sales',
    x='hour', y='amount',
    kind='bar', title='Hourly Sales Revenue'
)

dashboard.add_plot(
    sales_hourly, 'orders',
    x='hour', y='orders', 
    kind='line', title='Order Volume'
)

# System monitoring
dashboard.add_plot(
    server_health, 'cpu',
    x='timestamp', y='cpu_avg',
    kind='line', title='CPU Usage'
)

dashboard.add_plot(
    server_health, 'memory',
    x='timestamp', y='memory_avg',
    kind='line', title='Memory Usage'
)

dashboard.add_plot(
    server_health, 'health',
    x='timestamp', y='health_score',
    kind='line', title='System Health Score'
)

# Launch dashboard
dashboard.show(port=8080)
```

### Custom Visualization Components

```python
import plotly.graph_objects as go
from plotly.subplots import make_subplots

class CustomReactivePlot:
    def __init__(self, rx_df, config):
        self.rx_df = rx_df
        self.config = config
        self.figure = self.create_figure()
        
        # Subscribe to updates
        rx_df.on_update(self.update_plot)
    
    def create_figure(self):
        fig = make_subplots(
            rows=2, cols=2,
            subplot_titles=('Time Series', 'Distribution', 'Correlation', 'Statistics'),
            specs=[[{'secondary_y': True}, {'type': 'histogram'}],
                   [{'type': 'scatter'}, {'type': 'table'}]]
        )
        
        return fig
    
    def update_plot(self, df):
        # Clear existing traces
        self.figure.data = []
        
        # Time series plot
        self.figure.add_trace(
            go.Scatter(x=df['timestamp'], y=df['value'], name='Value'),
            row=1, col=1
        )
        
        # Distribution
        self.figure.add_trace(
            go.Histogram(x=df['value'], name='Distribution'),
            row=1, col=2
        )
        
        # Correlation heatmap
        if len(df.select_dtypes(include=[np.number]).columns) > 1:
            corr_matrix = df.select_dtypes(include=[np.number]).corr()
            self.figure.add_trace(
                go.Heatmap(z=corr_matrix.values, x=corr_matrix.columns, y=corr_matrix.columns),
                row=2, col=1
            )
        
        # Statistics table
        stats = df.describe()
        self.figure.add_trace(
            go.Table(
                header=dict(values=['Statistic', 'Value']),
                cells=dict(values=[stats.index, stats['value']])
            ),
            row=2, col=2
        )

# Usage
custom_plot = CustomReactivePlot(rx_df, config={})
```

These examples demonstrate the power and flexibility of rxdf for building real-time, reactive data applications across various domains including IoT, finance, manufacturing, and business intelligence. The key is to leverage the reactive nature of the library to build self-updating pipelines that respond automatically to data changes.
