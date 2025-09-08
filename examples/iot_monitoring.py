"""IoT monitoring example with reactive DataFrames."""
import pandas as pd
import numpy as np
from rxdf import RxDataFrame, from_mqtt, from_websocket, Dashboard
from rxdf.ml import ReactivePipeline
from sklearn.ensemble import IsolationForest
import json
import time
import threading


def iot_sensor_monitoring():
    """Example: IoT sensor monitoring with MQTT."""
    print("=== IoT Sensor Monitoring ===")
    
    # Note: This example requires an MQTT broker
    # For testing, you can use a public broker like test.mosquitto.org
    
    # Simulate IoT sensor data
    sensor_df = RxDataFrame()
    
    # Initialize with historical data
    historical = pd.DataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=100, freq='30S'),
        'device_id': np.random.choice(['sensor_01', 'sensor_02', 'sensor_03'], 100),
        'temperature': 22 + np.random.randn(100) * 2,
        'humidity': 45 + np.random.randn(100) * 5,
        'co2_ppm': 400 + np.random.randn(100) * 50,
        'motion_detected': np.random.choice([0, 1], 100, p=[0.9, 0.1])
    })
    sensor_df.update(historical)
    
    # Create aggregated views
    # Average by device
    device_stats = sensor_df.groupby('device_id').agg({
        'temperature': 'mean',
        'humidity': 'mean',
        'co2_ppm': 'mean',
        'motion_detected': 'sum'
    })
    
    # Rolling statistics for anomaly detection
    rolling_stats = sensor_df.rolling(window=10).agg({
        'temperature': ['mean', 'std'],
        'humidity': ['mean', 'std'],
        'co2_ppm': ['mean', 'std']
    })
    
    # Set up alerts
    def high_co2_alert(df):
        high_co2 = df[df['co2_ppm'] > 600]
        if not high_co2.empty:
            for _, row in high_co2.iterrows():
                print(f"⚠️  High CO2 Alert: {row['device_id']} - {row['co2_ppm']:.0f} ppm")
    
    def temperature_anomaly_alert(df):
        if 'temperature_std' in df.columns:
            anomalies = df[df['temperature'] > df['temperature_mean'] + 3 * df['temperature_std']]
            if not anomalies.empty:
                print(f"🌡️  Temperature anomaly detected!")
    
    sensor_df.alert(
        condition=lambda df: (df['co2_ppm'] > 600).any(),
        action=high_co2_alert
    )
    
    rolling_stats.alert(
        condition=lambda df: 'temperature_std' in df.columns and len(df) > 10,
        action=temperature_anomaly_alert
    )
    
    # Simulate sensor updates
    def simulate_sensors():
        devices = ['sensor_01', 'sensor_02', 'sensor_03']
        
        for i in range(20):
            time.sleep(1)
            
            # Generate sensor readings
            readings = []
            for device in devices:
                # Simulate different behaviors per device
                if device == 'sensor_01':
                    # Normal operation
                    temp = 22 + np.random.randn() * 2
                    humidity = 45 + np.random.randn() * 5
                    co2 = 400 + np.random.randn() * 50
                elif device == 'sensor_02':
                    # Gradually increasing CO2
                    temp = 23 + np.random.randn() * 2
                    humidity = 50 + np.random.randn() * 5
                    co2 = 400 + i * 10 + np.random.randn() * 30
                else:
                    # Occasional temperature spikes
                    temp = 22 + np.random.randn() * 2
                    if np.random.rand() > 0.9:
                        temp += 10  # Spike
                    humidity = 40 + np.random.randn() * 5
                    co2 = 450 + np.random.randn() * 40
                
                readings.append({
                    'timestamp': pd.Timestamp.now(),
                    'device_id': device,
                    'temperature': temp,
                    'humidity': humidity,
                    'co2_ppm': co2,
                    'motion_detected': np.random.choice([0, 1], p=[0.9, 0.1])
                })
            
            # Update DataFrame
            new_data = pd.DataFrame(readings)
            sensor_df.update(pd.concat([sensor_df.df, new_data]))
            
            print(f"\n--- Update {i+1} ---")
            print(f"Device stats:\n{device_stats.df}")
    
    # Start simulation
    simulate_sensors()


def smart_building_dashboard():
    """Example: Smart building monitoring dashboard."""
    print("\n=== Smart Building Dashboard ===")
    
    # Create data sources for different building systems
    
    # HVAC system
    hvac_df = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=100, freq='5min'),
        'floor': np.repeat(['Floor 1', 'Floor 2', 'Floor 3'], 34)[:100],
        'zone_temp': 22 + np.random.randn(100) * 1.5,
        'setpoint': 22,
        'energy_kwh': 50 + np.random.randn(100).cumsum() * 2
    })
    
    # Occupancy data
    occupancy_df = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=100, freq='5min'),
        'floor': np.repeat(['Floor 1', 'Floor 2', 'Floor 3'], 34)[:100],
        'occupancy_count': np.random.poisson(20, 100),
        'wifi_devices': np.random.poisson(35, 100)
    })
    
    # Energy optimization
    def optimize_hvac(hvac_data, occupancy_data):
        """Adjust HVAC based on occupancy."""
        merged = pd.merge(
            hvac_data, 
            occupancy_data[['timestamp', 'floor', 'occupancy_count']], 
            on=['timestamp', 'floor'],
            how='left'
        )
        
        # Adjust setpoint based on occupancy
        merged['optimized_setpoint'] = merged.apply(
            lambda row: 22 if row['occupancy_count'] > 10 else 20,
            axis=1
        )
        
        # Calculate potential savings
        merged['potential_savings'] = (
            merged['setpoint'] - merged['optimized_setpoint']
        ) * 5  # kWh per degree
        
        return merged
    
    # Create optimized view
    optimized_hvac = hvac_df.merge(occupancy_df).map(
        lambda df: optimize_hvac(df, occupancy_df.df)
    )
    
    # Create dashboard
    dashboard = Dashboard(title="Smart Building Monitor")
    
    # Temperature by floor
    dashboard.add_plot(
        hvac_df,
        plot_id='temperature',
        x='timestamp',
        y='zone_temp',
        kind='line',
        title='Zone Temperatures'
    )
    
    # Occupancy trends
    dashboard.add_plot(
        occupancy_df,
        plot_id='occupancy',
        x='timestamp',
        y='occupancy_count',
        kind='bar',
        title='Building Occupancy'
    )
    
    # Energy consumption
    dashboard.add_plot(
        hvac_df,
        plot_id='energy',
        x='timestamp',
        y='energy_kwh',
        kind='line',
        title='Energy Consumption'
    )
    
    # Potential savings
    dashboard.add_plot(
        optimized_hvac,
        plot_id='savings',
        x='timestamp',
        y='potential_savings',
        kind='bar',
        title='Potential Energy Savings'
    )
    
    print("Dashboard configured for smart building monitoring")
    # dashboard.show(port=8051)  # Uncomment to launch


def predictive_maintenance():
    """Example: Predictive maintenance with anomaly detection."""
    print("\n=== Predictive Maintenance System ===")
    
    # Create equipment sensor data
    equipment_df = RxDataFrame()
    
    # Historical normal operation data
    normal_data = pd.DataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=200, freq='10min'),
        'equipment_id': 'PUMP_001',
        'vibration_hz': 50 + np.random.randn(200) * 2,
        'temperature_c': 65 + np.random.randn(200) * 3,
        'pressure_bar': 4 + np.random.randn(200) * 0.2,
        'flow_rate_lpm': 100 + np.random.randn(200) * 5,
        'motor_current_a': 15 + np.random.randn(200) * 1
    })
    equipment_df.update(normal_data)
    
    # Create ML pipeline for anomaly detection
    pipeline = ReactivePipeline(equipment_df)
    
    # Feature engineering
    def engineer_features(df):
        df = df.copy()
        # Add derived features
        df['vibration_change'] = df['vibration_hz'].diff().fillna(0)
        df['temp_pressure_ratio'] = df['temperature_c'] / df['pressure_bar']
        df['power_estimate'] = df['motor_current_a'] * 230  # Voltage * Current
        
        # Rolling statistics
        for col in ['vibration_hz', 'temperature_c', 'motor_current_a']:
            df[f'{col}_rolling_mean'] = df[col].rolling(5, min_periods=1).mean()
            df[f'{col}_rolling_std'] = df[col].rolling(5, min_periods=1).std()
        
        return df.dropna()
    
    pipeline.add_preprocessor(engineer_features)
    
    # Train anomaly detection model
    anomaly_model = IsolationForest(contamination=0.05, random_state=42)
    
    features = [
        'vibration_hz', 'temperature_c', 'pressure_bar', 
        'flow_rate_lpm', 'motor_current_a',
        'vibration_change', 'temp_pressure_ratio',
        'vibration_hz_rolling_std', 'temperature_c_rolling_std'
    ]
    
    # Fit model on normal data
    preprocessed = engineer_features(normal_data)
    anomaly_model.fit(preprocessed[features])
    
    # Create reactive anomaly detection
    def detect_anomalies(df):
        if len(df) < 5:  # Need minimum data for features
            return df
        
        # Predict anomalies
        X = df[features]
        anomaly_scores = anomaly_model.decision_function(X)
        anomalies = anomaly_model.predict(X)
        
        df['anomaly_score'] = anomaly_scores
        df['is_anomaly'] = anomalies == -1
        df['health_score'] = 100 * (1 - np.abs(anomaly_scores) / np.abs(anomaly_scores).max())
        
        return df
    
    anomaly_df = equipment_df.map(
        lambda df: detect_anomalies(engineer_features(df))
    )
    
    # Maintenance alerts
    def maintenance_alert(df):
        anomalies = df[df['is_anomaly']]
        if not anomalies.empty:
            latest = anomalies.iloc[-1]
            print(f"\n🔧 MAINTENANCE ALERT - {latest['equipment_id']}")
            print(f"   Timestamp: {latest['timestamp']}")
            print(f"   Health Score: {latest['health_score']:.1f}%")
            print(f"   Abnormal readings:")
            
            # Check which parameters are abnormal
            normal_ranges = {
                'vibration_hz': (48, 52),
                'temperature_c': (60, 70),
                'pressure_bar': (3.6, 4.4),
                'motor_current_a': (13, 17)
            }
            
            for param, (low, high) in normal_ranges.items():
                value = latest[param]
                if value < low or value > high:
                    print(f"   - {param}: {value:.2f} (normal: {low}-{high})")
    
    anomaly_df.alert(
        condition=lambda df: df['is_anomaly'].any() if 'is_anomaly' in df.columns else False,
        action=maintenance_alert
    )
    
    # Simulate equipment degradation
    print("\nSimulating equipment operation...")
    for i in range(30):
        time.sleep(0.5)
        
        # Normal operation with gradual degradation
        degradation_factor = 1 + (i / 30) * 0.5
        
        new_reading = pd.DataFrame({
            'timestamp': [pd.Timestamp.now()],
            'equipment_id': ['PUMP_001'],
            'vibration_hz': [50 + np.random.randn() * 2 * degradation_factor],
            'temperature_c': [65 + np.random.randn() * 3 + i * 0.3],  # Gradual heating
            'pressure_bar': [4 + np.random.randn() * 0.2 - i * 0.01],  # Gradual pressure drop
            'flow_rate_lpm': [100 + np.random.randn() * 5 - i * 0.5],  # Reduced flow
            'motor_current_a': [15 + np.random.randn() * 1 + i * 0.1]  # Increased current draw
        })
        
        # Occasional spikes
        if np.random.rand() > 0.9:
            new_reading['vibration_hz'] *= 1.5
            
        equipment_df.update(pd.concat([equipment_df.df, new_reading]))
        
        if 'health_score' in anomaly_df.df.columns:
            current_health = anomaly_df.df['health_score'].iloc[-1]
            print(f"\rHealth Score: {current_health:.1f}%", end='')


if __name__ == "__main__":
    iot_sensor_monitoring()
    smart_building_dashboard()
    predictive_maintenance()
