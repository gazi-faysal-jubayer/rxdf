"""Model monitoring and drift detection."""
import pandas as pd
import numpy as np
from typing import Dict, List, Optional, Callable, Any
from datetime import datetime, timedelta
from collections import deque
import warnings


class ModelMonitor:
    """Monitor model performance and detect drift."""
    
    def __init__(self, window_size: int = 1000, 
                 drift_threshold: float = 0.1):
        """Initialize model monitor.
        
        Args:
            window_size: Size of rolling window for metrics
            drift_threshold: Threshold for drift detection
        """
        self.window_size = window_size
        self.drift_threshold = drift_threshold
        
        # Metrics storage
        self.prediction_history = deque(maxlen=window_size)
        self.feature_stats: Dict[str, Dict[str, deque]] = {}
        self.performance_metrics = deque(maxlen=window_size)
        self.alerts: List[Dict[str, Any]] = []
        
    def log_prediction(self, features: pd.Series, prediction: Any, 
                      actual: Optional[Any] = None):
        """Log a prediction for monitoring.
        
        Args:
            features: Input features
            prediction: Model prediction
            actual: Actual value (if available)
        """
        record = {
            'timestamp': datetime.now(),
            'features': features.to_dict(),
            'prediction': prediction,
            'actual': actual
        }
        self.prediction_history.append(record)
        
        # Update feature statistics
        for col, value in features.items():
            if col not in self.feature_stats:
                self.feature_stats[col] = {
                    'values': deque(maxlen=self.window_size),
                    'mean': deque(maxlen=100),
                    'std': deque(maxlen=100)
                }
            self.feature_stats[col]['values'].append(value)
            
    def calculate_drift(self, feature: str) -> float:
        """Calculate drift score for a feature.
        
        Args:
            feature: Feature name
            
        Returns:
            Drift score (0-1)
        """
        if feature not in self.feature_stats:
            return 0.0
            
        values = list(self.feature_stats[feature]['values'])
        if len(values) < 100:
            return 0.0
            
        # Split into old and new windows
        mid = len(values) // 2
        old_values = values[:mid]
        new_values = values[mid:]
        
        # Calculate statistics
        old_mean, old_std = np.mean(old_values), np.std(old_values)
        new_mean, new_std = np.mean(new_values), np.std(new_values)
        
        # Calculate drift using KL divergence approximation
        if old_std > 0 and new_std > 0:
            mean_diff = abs(new_mean - old_mean) / old_std
            std_ratio = new_std / old_std
            drift = mean_diff + abs(np.log(std_ratio))
            return min(drift / 10, 1.0)  # Normalize to 0-1
        
        return 0.0
        
    def check_drift(self) -> Dict[str, float]:
        """Check for feature drift.
        
        Returns:
            Dictionary of feature drift scores
        """
        drift_scores = {}
        
        for feature in self.feature_stats:
            drift = self.calculate_drift(feature)
            drift_scores[feature] = drift
            
            if drift > self.drift_threshold:
                self.alerts.append({
                    'type': 'feature_drift',
                    'feature': feature,
                    'drift_score': drift,
                    'timestamp': datetime.now()
                })
                
        return drift_scores
        
    def calculate_performance(self, metric_func: Callable) -> float:
        """Calculate performance metric on recent predictions.
        
        Args:
            metric_func: Function to calculate metric
            
        Returns:
            Metric value
        """
        recent_predictions = [
            p for p in self.prediction_history 
            if p['actual'] is not None
        ]
        
        if not recent_predictions:
            return np.nan
            
        predictions = [p['prediction'] for p in recent_predictions]
        actuals = [p['actual'] for p in recent_predictions]
        
        try:
            return metric_func(actuals, predictions)
        except Exception as e:
            warnings.warn(f"Error calculating metric: {e}")
            return np.nan
            
    def get_monitoring_report(self) -> Dict[str, Any]:
        """Get comprehensive monitoring report.
        
        Returns:
            Dictionary with monitoring metrics
        """
        drift_scores = self.check_drift()
        
        report = {
            'timestamp': datetime.now(),
            'total_predictions': len(self.prediction_history),
            'feature_drift': drift_scores,
            'max_drift': max(drift_scores.values()) if drift_scores else 0,
            'recent_alerts': self.alerts[-10:],  # Last 10 alerts
            'feature_statistics': {}
        }
        
        # Add feature statistics
        for feature, stats in self.feature_stats.items():
            values = list(stats['values'])
            if values:
                report['feature_statistics'][feature] = {
                    'mean': np.mean(values),
                    'std': np.std(values),
                    'min': np.min(values),
                    'max': np.max(values),
                    'count': len(values)
                }
                
        return report
        
    def create_dashboard_data(self) -> pd.DataFrame:
        """Create DataFrame for monitoring dashboard.
        
        Returns:
            DataFrame with monitoring metrics over time
        """
        # Aggregate predictions by time window
        time_windows = []
        
        for i in range(0, len(self.prediction_history), 10):
            window = list(self.prediction_history)[i:i+10]
            if window:
                timestamp = window[-1]['timestamp']
                
                # Calculate metrics for window
                metrics = {
                    'timestamp': timestamp,
                    'prediction_count': len(window)
                }
                
                # Add feature means
                for feature in self.feature_stats:
                    feature_values = [
                        p['features'].get(feature, np.nan) 
                        for p in window
                    ]
                    metrics[f'{feature}_mean'] = np.nanmean(feature_values)
                    
                time_windows.append(metrics)
                
        return pd.DataFrame(time_windows)
