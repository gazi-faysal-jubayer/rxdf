"""Reactive machine learning pipelines."""
import pandas as pd
import numpy as np
from typing import List, Optional, Callable, Dict, Any, Union, Tuple
from datetime import datetime
import threading
import pickle
import warnings

from ..core import RxDataFrame


class ReactiveModel:
    """A machine learning model that automatically retrains on data updates."""
    
    def __init__(self, model, features: List[str], target: str,
                 retrain_threshold: Optional[int] = None,
                 validation_split: float = 0.2):
        """Initialize reactive model.
        
        Args:
            model: Scikit-learn compatible model
            features: List of feature column names
            target: Target column name
            retrain_threshold: Number of new samples before retraining
            validation_split: Fraction of data for validation
        """
        self.model = model
        self.features = features
        self.target = target
        self.retrain_threshold = retrain_threshold
        self.validation_split = validation_split
        
        # Training state
        self._trained = False
        self._training_lock = threading.Lock()
        self._sample_count = 0
        self._last_train_size = 0
        self._metrics_history = []
        
    def fit(self, df: pd.DataFrame):
        """Train the model on DataFrame."""
        with self._training_lock:
            X = df[self.features]
            y = df[self.target]
            
            # Split data if validation requested
            if self.validation_split > 0:
                from sklearn.model_selection import train_test_split
                X_train, X_val, y_train, y_val = train_test_split(
                    X, y, test_size=self.validation_split, random_state=42
                )
            else:
                X_train, y_train = X, y
                X_val, y_val = None, None
                
            # Train model
            self.model.fit(X_train, y_train)
            self._trained = True
            self._last_train_size = len(df)
            
            # Calculate metrics if validation data available
            if X_val is not None:
                try:
                    score = self.model.score(X_val, y_val)
                    self._metrics_history.append({
                        'timestamp': datetime.now(),
                        'train_size': len(X_train),
                        'val_score': score
                    })
                except Exception as e:
                    warnings.warn(f"Could not calculate validation score: {e}")
                    
    def predict(self, df: pd.DataFrame) -> np.ndarray:
        """Make predictions on DataFrame."""
        if not self._trained:
            raise ValueError("Model not trained yet")
            
        X = df[self.features]
        return self.model.predict(X)
        
    def should_retrain(self, new_sample_count: int) -> bool:
        """Check if model should be retrained."""
        if not self._trained:
            return True
            
        if self.retrain_threshold:
            samples_since_training = new_sample_count - self._last_train_size
            return samples_since_training >= self.retrain_threshold
            
        return False
        

class ReactivePipeline:
    """Complete ML pipeline with automatic retraining."""
    
    def __init__(self, rx_df: RxDataFrame):
        """Initialize pipeline with reactive DataFrame."""
        self.rx_df = rx_df
        self.models: Dict[str, ReactiveModel] = {}
        self.preprocessors: List[Callable] = []
        self.predictions_df = RxDataFrame()
        
        # Subscribe to updates
        self.subscription = rx_df.on_update(self._on_data_update)
        
    def add_preprocessor(self, func: Callable[[pd.DataFrame], pd.DataFrame]):
        """Add preprocessing step.
        
        Args:
            func: Function that transforms DataFrame
        """
        self.preprocessors.append(func)
        
    def add_model(self, name: str, model: ReactiveModel):
        """Add a model to the pipeline.
        
        Args:
            name: Model name
            model: ReactiveModel instance
        """
        self.models[name] = model
        
    def train_model(self, model, features: List[str], target: str,
                    retrain_threshold: Optional[int] = 100,
                    validation_split: float = 0.2) -> ReactiveModel:
        """Create and train a reactive model.
        
        Args:
            model: Scikit-learn compatible model
            features: Feature column names
            target: Target column name
            retrain_threshold: Samples before retraining
            validation_split: Validation fraction
            
        Returns:
            ReactiveModel instance
        """
        reactive_model = ReactiveModel(
            model=model,
            features=features,
            target=target,
            retrain_threshold=retrain_threshold,
            validation_split=validation_split
        )
        
        # Initial training
        df = self._preprocess(self.rx_df.df)
        if len(df) > 0:
            reactive_model.fit(df)
            
        return reactive_model
        
    def predict(self, model_name: str, features: Optional[List[str]] = None) -> RxDataFrame:
        """Create predictions using a model.
        
        Args:
            model_name: Name of model to use
            features: Feature columns (uses model's default if None)
            
        Returns:
            RxDataFrame with predictions
        """
        if model_name not in self.models:
            raise ValueError(f"Model '{model_name}' not found")
            
        model = self.models[model_name]
        
        def make_predictions(df):
            # Preprocess
            df = self._preprocess(df)
            
            # Make predictions
            if len(df) > 0:
                predictions = model.predict(df)
                result = df.copy()
                result[f'{model_name}_prediction'] = predictions
                return result
            return df
            
        return self.rx_df.map(make_predictions)
        
    def _preprocess(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply preprocessing steps."""
        result = df.copy()
        for preprocessor in self.preprocessors:
            result = preprocessor(result)
        return result
        
    def _on_data_update(self, df: pd.DataFrame):
        """Handle data updates - check if retraining needed."""
        df = self._preprocess(df)
        
        for name, model in self.models.items():
            if model.should_retrain(len(df)):
                print(f"Retraining model '{name}'...")
                try:
                    model.fit(df)
                    print(f"Model '{name}' retrained successfully")
                except Exception as e:
                    print(f"Error retraining model '{name}': {e}")
                    
    def anomaly_detection(self, model_name: str, threshold: float = 3.0) -> RxDataFrame:
        """Create anomaly detection based on prediction errors.
        
        Args:
            model_name: Model to use for predictions
            threshold: Standard deviations for anomaly threshold
            
        Returns:
            RxDataFrame with anomaly flags
        """
        predictions_df = self.predict(model_name)
        
        def detect_anomalies(df):
            if f'{model_name}_prediction' not in df.columns:
                return df
                
            model = self.models[model_name]
            actual = df[model.target]
            predicted = df[f'{model_name}_prediction']
            
            # Calculate errors
            errors = np.abs(actual - predicted)
            
            # Calculate threshold
            mean_error = errors.mean()
            std_error = errors.std()
            anomaly_threshold = mean_error + (threshold * std_error)
            
            # Flag anomalies
            result = df.copy()
            result[f'{model_name}_anomaly'] = errors > anomaly_threshold
            result[f'{model_name}_error'] = errors
            
            return result
            
        return predictions_df.map(detect_anomalies)
        
    def get_metrics(self, model_name: str) -> pd.DataFrame:
        """Get training metrics history for a model.
        
        Args:
            model_name: Model name
            
        Returns:
            DataFrame with metrics history
        """
        if model_name not in self.models:
            raise ValueError(f"Model '{model_name}' not found")
            
        model = self.models[model_name]
        return pd.DataFrame(model._metrics_history)
        
    def save_model(self, model_name: str, file_path: str):
        """Save a trained model to file.
        
        Args:
            model_name: Model name
            file_path: Path to save model
        """
        if model_name not in self.models:
            raise ValueError(f"Model '{model_name}' not found")
            
        model = self.models[model_name]
        with open(file_path, 'wb') as f:
            pickle.dump(model, f)
            
    def load_model(self, model_name: str, file_path: str):
        """Load a trained model from file.
        
        Args:
            model_name: Model name to register as
            file_path: Path to load model from
        """
        with open(file_path, 'rb') as f:
            model = pickle.load(f)
        self.models[model_name] = model
