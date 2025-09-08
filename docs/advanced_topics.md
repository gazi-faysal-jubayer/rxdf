# Advanced Topics

This section covers advanced features and optimization techniques for rxdf.

## Performance Optimization

### Lazy Evaluation

rxdf uses lazy evaluation by default, meaning computations are only performed when data is accessed:

```python
# Pipeline is defined but not executed
pipeline = (rx_df
    .filter(lambda df: df['value'] > 100)
    .map(lambda df: df.assign(squared=df['value']**2))
    .groupby('category').agg({'squared': 'sum'}))

# Computation happens only when accessing data
result = pipeline.df  # Triggers computation
```

### Delta Updates

For large datasets, enable delta updates to process only changed data:

```python
class DeltaRxDataFrame(RxDataFrame):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._last_hash = None
        self._enable_deltas = True
    
    def _get_delta(self, new_df):
        """Get only the changed rows."""
        if self._last_hash is None:
            return new_df
        
        # Simple implementation - in practice, use more sophisticated diffing
        current_hash = pd.util.hash_pandas_object(new_df).sum()
        if current_hash != self._last_hash:
            self._last_hash = current_hash
            return new_df.tail(len(new_df) - len(self._df))
        return pd.DataFrame()

# Usage
rx_df = DeltaRxDataFrame(large_dataset)
```

### Memory Management

```python
from collections import deque

class BufferedRxDataFrame(RxDataFrame):
    def __init__(self, *args, max_buffer_size=10000, **kwargs):
        super().__init__(*args, **kwargs)
        self.max_buffer_size = max_buffer_size
        self._buffer = deque(maxlen=max_buffer_size)
    
    def update(self, new_data):
        # Keep only recent data in memory
        if len(self._df) > self.max_buffer_size:
            self._df = self._df.tail(self.max_buffer_size // 2)
        super().update(new_data)

# Usage for streaming data
streaming_df = BufferedRxDataFrame(max_buffer_size=5000)
```

## Async Operations

### Async Data Sources

```python
import asyncio
import aiohttp

class AsyncAPISource:
    def __init__(self, url, rx_df, poll_interval=5):
        self.url = url
        self.rx_df = rx_df
        self.poll_interval = poll_interval
        self._running = False
    
    async def start(self):
        self._running = True
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(self.url) as response:
                        data = await response.json()
                        df = pd.DataFrame(data)
                        self.rx_df.update(df)
            except Exception as e:
                print(f"Error fetching data: {e}")
            
            await asyncio.sleep(self.poll_interval)
    
    def stop(self):
        self._running = False

# Usage
async def main():
    rx_df = RxDataFrame()
    source = AsyncAPISource("https://api.example.com/data", rx_df)
    await source.start()

# Run with: asyncio.run(main())
```

### Async Event Handlers

```python
class AsyncRxDataFrame(RxDataFrame):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._async_handlers = []
    
    def on_update_async(self, async_handler):
        """Register async event handler."""
        self._async_handlers.append(async_handler)
    
    def _notify_async(self, value):
        """Notify async handlers."""
        async def notify_all():
            tasks = []
            for handler in self._async_handlers:
                tasks.append(handler(value))
            await asyncio.gather(*tasks, return_exceptions=True)
        
        # Run in background
        asyncio.create_task(notify_all())
    
    def update(self, new_data):
        super().update(new_data)
        if self._async_handlers:
            self._notify_async(self)

# Usage
async def async_processor(df):
    # Simulate async processing
    await asyncio.sleep(0.1)
    result = df.groupby('category').agg({'value': 'mean'})
    await save_to_database(result)

rx_df = AsyncRxDataFrame()
rx_df.on_update_async(async_processor)
```

## Custom Operators

### Creating Custom Operators

```python
def custom_filter(rx_df, condition_func, window_size=1):
    """Custom filter with windowing."""
    def apply_windowed_filter(df):
        # Apply filter to rolling windows
        results = []
        for i in range(len(df) - window_size + 1):
            window = df.iloc[i:i+window_size]
            if condition_func(window):
                results.append(window.iloc[-1])
        
        return pd.DataFrame(results) if results else pd.DataFrame()
    
    return rx_df.map(apply_windowed_filter)

# Usage
filtered = custom_filter(
    rx_df, 
    condition_func=lambda window: window['value'].std() < 1.0,
    window_size=5
)
```

### Operator Composition

```python
from functools import partial

class OperatorChain:
    def __init__(self, rx_df):
        self.rx_df = rx_df
        self._operations = []
    
    def add_operation(self, op_func, *args, **kwargs):
        self._operations.append(partial(op_func, *args, **kwargs))
        return self
    
    def execute(self):
        result = self.rx_df
        for operation in self._operations:
            result = operation(result)
        return result

# Define reusable operations
def outlier_detection(rx_df, column, threshold=3):
    return rx_df.filter(lambda df: abs(df[column] - df[column].mean()) <= threshold * df[column].std())

def smooth_data(rx_df, window=5):
    return rx_df.rolling(window=window).mean()

def add_features(rx_df):
    return rx_df.map(lambda df: df.assign(
        value_squared=df['value']**2,
        value_log=np.log(df['value'] + 1)
    ))

# Chain operations
chain = (OperatorChain(rx_df)
    .add_operation(outlier_detection, 'value', threshold=2)
    .add_operation(smooth_data, window=3)
    .add_operation(add_features)
    .execute())
```

## Error Handling and Resilience

### Robust Data Sources

```python
import time
from typing import Optional

class ResilientAPISource:
    def __init__(self, url, rx_df, poll_interval=5, max_retries=3, backoff_factor=2):
        self.url = url
        self.rx_df = rx_df
        self.poll_interval = poll_interval
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self._consecutive_failures = 0
    
    def fetch_with_retry(self):
        for attempt in range(self.max_retries):
            try:
                response = requests.get(self.url, timeout=10)
                response.raise_for_status()
                data = response.json()
                
                # Reset failure counter on success
                self._consecutive_failures = 0
                return pd.DataFrame(data)
                
            except Exception as e:
                wait_time = self.backoff_factor ** attempt
                print(f"Attempt {attempt + 1} failed: {e}. Waiting {wait_time}s...")
                time.sleep(wait_time)
        
        # All retries failed
        self._consecutive_failures += 1
        if self._consecutive_failures > 5:
            print("Too many consecutive failures. Check data source.")
        
        return None
    
    def poll(self):
        while True:
            data = self.fetch_with_retry()
            if data is not None:
                self.rx_df.update(data)
            
            time.sleep(self.poll_interval)

# Usage
resilient_source = ResilientAPISource("https://unreliable-api.com/data", rx_df)
```

### Error Handling in Pipelines

```python
class SafeRxDataFrame(RxDataFrame):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._error_handlers = []
    
    def add_error_handler(self, handler):
        self._error_handlers.append(handler)
    
    def safe_apply(self, func, df):
        """Apply function with error handling."""
        try:
            return func(df)
        except Exception as e:
            for handler in self._error_handlers:
                handler(e, df)
            return df  # Return original data on error
    
    def map(self, func):
        safe_func = lambda df: self.safe_apply(func, df)
        return super().map(safe_func)

# Error handlers
def log_error(error, df):
    print(f"Error in pipeline: {error}")
    # Log to file, send alert, etc.

def fallback_processing(error, df):
    # Implement fallback logic
    return df.fillna(0)

# Usage
safe_df = SafeRxDataFrame(data)
safe_df.add_error_handler(log_error)
safe_df.add_error_handler(fallback_processing)
```

## Scaling and Distribution

### Distributed Processing with Dask

```python
import dask.dataframe as dd
from dask.distributed import Client

class DaskRxDataFrame(RxDataFrame):
    def __init__(self, *args, npartitions=4, **kwargs):
        super().__init__(*args, **kwargs)
        self.npartitions = npartitions
        self._dask_client = Client()  # Connect to Dask cluster
    
    @property
    def dask_df(self):
        """Get Dask DataFrame representation."""
        return dd.from_pandas(self._df, npartitions=self.npartitions)
    
    def parallel_map(self, func):
        """Apply function in parallel using Dask."""
        def dask_apply(df):
            dask_df = dd.from_pandas(df, npartitions=self.npartitions)
            result = dask_df.map_partitions(func)
            return result.compute()
        
        return super().map(dask_apply)
    
    def parallel_groupby(self, by):
        """Parallel groupby operations."""
        def dask_groupby(df):
            dask_df = dd.from_pandas(df, npartitions=self.npartitions)
            return dask_df.groupby(by).agg({'value': 'mean'}).compute()
        
        return super().map(dask_groupby)

# Usage with Dask cluster
dask_df = DaskRxDataFrame(large_dataset, npartitions=8)
result = dask_df.parallel_map(expensive_transformation)
```

### Multi-process Data Sources

```python
import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor

class MultiProcessSource:
    def __init__(self, sources, rx_df, max_workers=4):
        self.sources = sources
        self.rx_df = rx_df
        self.max_workers = max_workers
    
    def fetch_data(self, source_config):
        """Fetch data from a single source."""
        # Implementation depends on source type
        url, params = source_config
        response = requests.get(url, params=params)
        return pd.DataFrame(response.json())
    
    def poll_all_sources(self):
        """Poll all sources in parallel."""
        with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
            futures = []
            for source in self.sources:
                future = executor.submit(self.fetch_data, source)
                futures.append(future)
            
            results = []
            for future in futures:
                try:
                    data = future.result(timeout=30)
                    results.append(data)
                except Exception as e:
                    print(f"Source failed: {e}")
            
            if results:
                combined = pd.concat(results, ignore_index=True)
                self.rx_df.update(combined)

# Usage
sources = [
    ("https://api1.com/data", {"key": "value1"}),
    ("https://api2.com/data", {"key": "value2"}),
    ("https://api3.com/data", {"key": "value3"}),
]
multi_source = MultiProcessSource(sources, rx_df, max_workers=3)
```

## Advanced ML Integration

### Custom Model Adapters

```python
class TorchModelAdapter:
    """Adapter for PyTorch models in reactive pipelines."""
    
    def __init__(self, model_class, model_kwargs=None):
        self.model_class = model_class
        self.model_kwargs = model_kwargs or {}
        self.model = None
        self._is_trained = False
    
    def fit(self, X, y):
        import torch
        import torch.nn as nn
        
        self.model = self.model_class(**self.model_kwargs)
        
        # Convert to tensors
        X_tensor = torch.FloatTensor(X.values)
        y_tensor = torch.FloatTensor(y.values)
        
        # Simple training loop
        optimizer = torch.optim.Adam(self.model.parameters())
        criterion = nn.MSELoss()
        
        for epoch in range(100):
            optimizer.zero_grad()
            predictions = self.model(X_tensor)
            loss = criterion(predictions, y_tensor.unsqueeze(1))
            loss.backward()
            optimizer.step()
        
        self._is_trained = True
    
    def predict(self, X):
        if not self._is_trained:
            raise ValueError("Model not trained")
        
        import torch
        with torch.no_grad():
            X_tensor = torch.FloatTensor(X.values)
            predictions = self.model(X_tensor)
            return predictions.numpy().flatten()

# Usage in reactive pipeline
torch_adapter = TorchModelAdapter(SimpleNeuralNet, {'input_size': 10, 'hidden_size': 20})

reactive_model = pipeline.train_model(
    model=torch_adapter,
    features=feature_columns,
    target='target',
    retrain_threshold=500
)
```

### Model Ensembles

```python
class EnsembleReactiveModel:
    def __init__(self, models_config):
        self.models_config = models_config
        self.models = {}
        self.weights = {}
    
    def fit(self, X, y):
        total_weight = 0
        for name, (model, weight) in self.models_config.items():
            # Train individual model
            model.fit(X, y)
            self.models[name] = model
            
            # Calculate weight based on validation performance
            val_score = self._validate_model(model, X, y)
            self.weights[name] = weight * val_score
            total_weight += self.weights[name]
        
        # Normalize weights
        for name in self.weights:
            self.weights[name] /= total_weight
    
    def predict(self, X):
        predictions = np.zeros(len(X))
        
        for name, model in self.models.items():
            pred = model.predict(X)
            predictions += pred * self.weights[name]
        
        return predictions
    
    def _validate_model(self, model, X, y):
        # Simple validation - use cross-validation in practice
        from sklearn.model_selection import train_test_split
        from sklearn.metrics import r2_score
        
        X_train, X_val, y_train, y_val = train_test_split(X, y, test_size=0.2)
        model.fit(X_train, y_train)
        pred = model.predict(X_val)
        return r2_score(y_val, pred)

# Usage
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.svm import SVR

ensemble_config = {
    'rf': (RandomForestRegressor(), 0.4),
    'linear': (LinearRegression(), 0.3),
    'svm': (SVR(), 0.3)
}

ensemble_model = EnsembleReactiveModel(ensemble_config)
```

## Security and Authentication

### Secure Data Sources

```python
import ssl
import certifi
from cryptography.fernet import Fernet

class SecureAPISource:
    def __init__(self, url, rx_df, api_key, encryption_key=None):
        self.url = url
        self.rx_df = rx_df
        self.api_key = api_key
        self.encryption_key = encryption_key
        self.cipher = Fernet(encryption_key) if encryption_key else None
    
    def fetch_data(self):
        # Use SSL context
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        
        headers = {
            'Authorization': f'Bearer {self.api_key}',
            'User-Agent': 'rxdf/1.0',
            'Accept': 'application/json'
        }
        
        try:
            response = requests.get(
                self.url, 
                headers=headers,
                verify=ssl_context.check_hostname,
                timeout=30
            )
            response.raise_for_status()
            
            data = response.json()
            
            # Decrypt if needed
            if self.cipher and 'encrypted_data' in data:
                decrypted = self.cipher.decrypt(data['encrypted_data'].encode())
                data = json.loads(decrypted.decode())
            
            return pd.DataFrame(data)
            
        except Exception as e:
            print(f"Secure fetch failed: {e}")
            return None

# Usage
secure_source = SecureAPISource(
    url="https://secure-api.com/data",
    rx_df=rx_df,
    api_key="your-api-key",
    encryption_key=Fernet.generate_key()
)
```

## Testing Reactive Pipelines

### Unit Testing

```python
import unittest
from unittest.mock import Mock, patch

class TestReactivePipeline(unittest.TestCase):
    def setUp(self):
        self.test_data = pd.DataFrame({
            'timestamp': pd.date_range('2024-01-01', periods=10, freq='H'),
            'value': range(10),
            'category': ['A'] * 5 + ['B'] * 5
        })
        self.rx_df = RxDataFrame(self.test_data)
    
    def test_filter_operation(self):
        """Test filter operation."""
        filtered = self.rx_df.filter(lambda df: df['value'] > 5)
        self.assertEqual(len(filtered.df), 4)
        self.assertTrue(all(filtered.df['value'] > 5))
    
    def test_reactive_updates(self):
        """Test that updates propagate correctly."""
        filtered = self.rx_df.filter(lambda df: df['value'] > 5)
        
        # Add new data
        new_data = pd.DataFrame({
            'timestamp': [pd.Timestamp('2024-01-01 10:00')],
            'value': [15],
            'category': ['A']
        })
        
        self.rx_df.update(pd.concat([self.rx_df.df, new_data]))
        
        # Check that filtered view updated
        self.assertTrue(15 in filtered.df['value'].values)
    
    def test_event_callbacks(self):
        """Test event system."""
        callback_called = False
        
        def test_callback(df):
            nonlocal callback_called
            callback_called = True
        
        self.rx_df.on_update(test_callback)
        self.rx_df.update(self.test_data)
        
        self.assertTrue(callback_called)
    
    @patch('requests.get')
    def test_api_source(self, mock_get):
        """Test API data source."""
        mock_response = Mock()
        mock_response.json.return_value = [{'value': 1}, {'value': 2}]
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        from rxdf import from_api
        rx_api = from_api("https://test.com/api", poll_interval=None)
        
        self.assertEqual(len(rx_api.df), 2)
        mock_get.assert_called_once()

if __name__ == '__main__':
    unittest.main()
```

### Integration Testing

```python
class IntegrationTest:
    def __init__(self):
        self.test_results = []
    
    def test_end_to_end_pipeline(self):
        """Test complete pipeline with multiple stages."""
        # Create test data source
        test_source = MockDataSource()
        rx_df = RxDataFrame()
        
        # Build pipeline
        processed = (rx_df
            .filter(lambda df: df['value'] > 0)
            .map(lambda df: df.assign(processed=True))
            .groupby('category').agg({'value': 'sum'}))
        
        # Set up validation
        def validate_result(df):
            assert 'processed' in df.columns
            assert len(df) > 0
            self.test_results.append('validation_passed')
        
        processed.on_update(validate_result)
        
        # Simulate data flow
        for i in range(10):
            test_data = test_source.generate_data()
            rx_df.update(test_data)
        
        # Verify results
        assert len(self.test_results) > 0

# Run integration test
integration_test = IntegrationTest()
integration_test.test_end_to_end_pipeline()
```

These advanced topics demonstrate how to build production-ready reactive data applications with rxdf, including performance optimization, error handling, scaling, and testing strategies.
