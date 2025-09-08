"""Machine learning pipeline examples."""
import pandas as pd
import numpy as np
from sklearn.linear_model import LinearRegression
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import StandardScaler
from rxdf import RxDataFrame, from_api
from rxdf.ml import ReactivePipeline, ReactiveModel, ModelMonitor
import time


def basic_ml_pipeline():
    """Example: Basic ML pipeline with auto-retraining."""
    print("=== Basic ML Pipeline ===")
    
    # Create synthetic time series data
    dates = pd.date_range('2024-01-01', periods=200, freq='H')
    trend = np.linspace(100, 200, 200)
    seasonal = 10 * np.sin(np.arange(200) * 2 * np.pi / 24)
    noise = np.random.randn(200) * 5
    
    data = pd.DataFrame({
        'timestamp': dates,
        'hour': dates.hour,
        'day_of_week': dates.dayofweek,
        'value': trend + seasonal + noise,
        'feature1': np.random.randn(200),
        'feature2': np.random.randn(200) * 2 + 5
    })
    
    # Create reactive DataFrame
    rx_df = RxDataFrame(data[:100])  # Start with first 100 points
    
    # Create ML pipeline
    pipeline = ReactivePipeline(rx_df)
    
    # Add preprocessing
    def preprocess(df):
        df = df.copy()
        # Add lag features
        df['value_lag1'] = df['value'].shift(1)
        df['value_lag2'] = df['value'].shift(2)
        df['value_ma'] = df['value'].rolling(5, min_periods=1).mean()
        return df.dropna()
    
    pipeline.add_preprocessor(preprocess)
    
    # Train reactive model
    model = pipeline.train_model(
        model=LinearRegression(),
        features=['hour', 'day_of_week', 'feature1', 'feature2', 
                 'value_lag1', 'value_lag2', 'value_ma'],
        target='value',
        retrain_threshold=20,  # Retrain every 20 new samples
        validation_split=0.2
    )
    
    # Add to pipeline
    pipeline.add_model('linear_model', model)
    
    # Create predictions
    predictions_df = pipeline.predict('linear_model')
    
    # Set up monitoring
    def print_performance(df):
        if 'linear_model_prediction' in df.columns:
            actual = df['value']
            predicted = df['linear_model_prediction']
            mae = np.mean(np.abs(actual - predicted))
            print(f"Model MAE: {mae:.2f}")
    
    predictions_df.on_update(print_performance)
    
    # Simulate streaming data
    print("\nStreaming new data...")
    for i in range(5):
        time.sleep(1)
        new_data = data[100 + i*20:100 + (i+1)*20]
        rx_df.update(pd.concat([rx_df.df, new_data]))
        print(f"Added {len(new_data)} new samples")


def anomaly_detection_pipeline():
    """Example: Anomaly detection with reactive models."""
    print("\n=== Anomaly Detection Pipeline ===")
    
    # Create data with anomalies
    n_samples = 300
    dates = pd.date_range('2024-01-01', periods=n_samples, freq='15min')
    
    # Normal pattern with anomalies
    normal_data = 50 + 10 * np.sin(np.arange(n_samples) * 2 * np.pi / 96) + np.random.randn(n_samples) * 2
    
    # Inject anomalies
    anomaly_indices = np.random.choice(n_samples, 20, replace=False)
    normal_data[anomaly_indices] += np.random.choice([-20, 20], 20) * np.random.rand(20)
    
    sensor_data = pd.DataFrame({
        'timestamp': dates,
        'sensor_value': normal_data,
        'temperature': 20 + np.random.randn(n_samples) * 2,
        'pressure': 1013 + np.random.randn(n_samples) * 5
    })
    
    # Create reactive DataFrame
    rx_sensor = RxDataFrame(sensor_data[:100])
    
    # Create pipeline
    pipeline = ReactivePipeline(rx_sensor)
    
    # Train anomaly detection model
    anomaly_model = pipeline.train_model(
        model=RandomForestRegressor(n_estimators=50),
        features=['temperature', 'pressure'],
        target='sensor_value',
        retrain_threshold=50
    )
    
    pipeline.add_model('anomaly_detector', anomaly_model)
    
    # Create anomaly detection
    anomalies_df = pipeline.anomaly_detection('anomaly_detector', threshold=2.5)
    
    # Set up alerts
    def anomaly_alert(df):
        anomaly_mask = df['anomaly_detector_anomaly']
        if anomaly_mask.any():
            anomaly_values = df.loc[anomaly_mask, 'sensor_value'].values
            print(f"🚨 ANOMALY DETECTED! Values: {anomaly_values}")
    
    anomalies_df.alert(
        condition=lambda df: df['anomaly_detector_anomaly'].any(),
        action=anomaly_alert
    )
    
    # Stream remaining data
    print("\nMonitoring for anomalies...")
    for i in range(10):
        time.sleep(1)
        new_data = sensor_data[100 + i*20:100 + (i+1)*20]
        rx_sensor.update(pd.concat([rx_sensor.df, new_data]))


def model_monitoring_example():
    """Example: Model monitoring and drift detection."""
    print("\n=== Model Monitoring Example ===")
    
    # Create synthetic data with drift
    n_samples = 500
    
    # First half - one distribution
    X1 = np.random.randn(250, 3)
    y1 = X1[:, 0] * 2 + X1[:, 1] * 1.5 + X1[:, 2] * 0.5 + np.random.randn(250) * 0.1
    
    # Second half - shifted distribution (drift)
    X2 = np.random.randn(250, 3) + np.array([0.5, 1.0, 0.2])  # Drift in features
    y2 = X2[:, 0] * 2.5 + X2[:, 1] * 1.2 + X2[:, 2] * 0.8 + np.random.randn(250) * 0.15
    
    # Combine data
    X = np.vstack([X1, X2])
    y = np.hstack([y1, y2])
    
    data = pd.DataFrame(X, columns=['feature1', 'feature2', 'feature3'])
    data['target'] = y
    data['timestamp'] = pd.date_range('2024-01-01', periods=n_samples, freq='5min')
    
    # Create reactive DataFrame
    rx_df = RxDataFrame(data[:100])
    
    # Create pipeline with monitoring
    pipeline = ReactivePipeline(rx_df)
    monitor = ModelMonitor(window_size=200, drift_threshold=0.15)
    
    # Train model
    model = pipeline.train_model(
        model=LinearRegression(),
        features=['feature1', 'feature2', 'feature3'],
        target='target',
        retrain_threshold=50
    )
    
    pipeline.add_model('monitored_model', model)
    
    # Create predictions with monitoring
    predictions_df = pipeline.predict('monitored_model')
    
    def monitor_predictions(df):
        if 'monitored_model_prediction' in df.columns:
            # Log predictions to monitor
            for idx, row in df.iterrows():
                features = row[['feature1', 'feature2', 'feature3']]
                prediction = row['monitored_model_prediction']
                actual = row['target']
                monitor.log_prediction(features, prediction, actual)
            
            # Check for drift
            drift_scores = monitor.check_drift()
            max_drift = max(drift_scores.values()) if drift_scores else 0
            
            if max_drift > 0.1:
                print(f"⚠️  Feature drift detected! Max drift: {max_drift:.3f}")
                print(f"   Drift scores: {drift_scores}")
    
    predictions_df.on_update(monitor_predictions)
    
    # Stream data with drift
    print("\nStreaming data (drift will occur halfway)...")
    for i in range(20):
        time.sleep(0.5)
        new_data = data[100 + i*20:100 + (i+1)*20]
        rx_df.update(pd.concat([rx_df.df, new_data]))
        
        if i == 10:
            print("\n--- Data distribution shift occurring ---")
    
    # Print final monitoring report
    print("\n=== Monitoring Report ===")
    report = monitor.get_monitoring_report()
    print(f"Total predictions: {report['total_predictions']}")
    print(f"Max drift score: {report['max_drift']:.3f}")
    print(f"Feature statistics: {report['feature_statistics']}")


def ensemble_pipeline():
    """Example: Ensemble model pipeline."""
    print("\n=== Ensemble Model Pipeline ===")
    
    # Create complex dataset
    n_samples = 300
    X = np.random.randn(n_samples, 5)
    
    # Non-linear target
    y = (X[:, 0]**2 + 
         np.sin(X[:, 1] * 2) + 
         X[:, 2] * X[:, 3] + 
         np.exp(X[:, 4] * 0.5) + 
         np.random.randn(n_samples) * 0.5)
    
    data = pd.DataFrame(X, columns=[f'feature{i+1}' for i in range(5)])
    data['target'] = y
    
    # Create reactive DataFrame
    rx_df = RxDataFrame(data[:150])
    
    # Create pipeline
    pipeline = ReactivePipeline(rx_df)
    
    # Add multiple models
    features = [f'feature{i+1}' for i in range(5)]
    
    # Linear model
    linear_model = pipeline.train_model(
        model=LinearRegression(),
        features=features,
        target='target',
        retrain_threshold=30
    )
    pipeline.add_model('linear', linear_model)
    
    # Random Forest
    rf_model = pipeline.train_model(
        model=RandomForestRegressor(n_estimators=20),
        features=features,
        target='target',
        retrain_threshold=30
    )
    pipeline.add_model('random_forest', rf_model)
    
    # Create ensemble predictions
    linear_pred = pipeline.predict('linear')
    rf_pred = pipeline.predict('random_forest')
    
    # Combine predictions
    def ensemble_predict(df):
        if 'linear_prediction' in df.columns and 'random_forest_prediction' in df.columns:
            # Simple average ensemble
            df['ensemble_prediction'] = (
                df['linear_prediction'] * 0.3 + 
                df['random_forest_prediction'] * 0.7
            )
            
            # Calculate errors
            df['ensemble_error'] = np.abs(df['ensemble_prediction'] - df['target'])
            df['linear_error'] = np.abs(df['linear_prediction'] - df['target'])
            df['rf_error'] = np.abs(df['random_forest_prediction'] - df['target'])
            
            # Print comparison
            print(f"\nModel Performance (MAE):")
            print(f"  Linear: {df['linear_error'].mean():.3f}")
            print(f"  Random Forest: {df['rf_error'].mean():.3f}")
            print(f"  Ensemble: {df['ensemble_error'].mean():.3f}")
        
        return df
    
    # Merge predictions
    ensemble_df = rf_pred.map(lambda df: ensemble_predict(
        pd.merge(df, linear_pred.df[['linear_prediction']], 
                left_index=True, right_index=True)
    ))
    
    # Stream new data
    print("\nStreaming new data to ensemble...")
    for i in range(5):
        time.sleep(1)
        new_data = data[150 + i*30:150 + (i+1)*30]
        rx_df.update(pd.concat([rx_df.df, new_data]))


if __name__ == "__main__":
    basic_ml_pipeline()
    anomaly_detection_pipeline()
    model_monitoring_example()
    ensemble_pipeline()
