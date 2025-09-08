"""IoT data sources - MQTT and WebSocket support."""
import pandas as pd
from typing import Optional, Callable, Dict, Any, List
import threading
import json
from datetime import datetime
from collections import deque

from ..core import RxDataFrame


def from_mqtt(broker: str, port: int = 1883, topic: str = "#",
              username: Optional[str] = None,
              password: Optional[str] = None,
              max_buffer: int = 1000,
              transform: Optional[Callable] = None) -> RxDataFrame:
    """Create RxDataFrame from MQTT broker.
    
    Args:
        broker: MQTT broker hostname
        port: MQTT broker port
        topic: MQTT topic to subscribe to
        username: Optional username for authentication
        password: Optional password for authentication
        max_buffer: Maximum number of messages to buffer
        transform: Optional function to transform messages
        
    Returns:
        RxDataFrame that updates with MQTT messages
    """
    try:
        import paho.mqtt.client as mqtt
    except ImportError:
        raise ImportError("paho-mqtt required for MQTT support. Install with: pip install paho-mqtt")
    
    # Create DataFrame with buffer
    rx_df = RxDataFrame()
    message_buffer = deque(maxlen=max_buffer)
    lock = threading.Lock()
    
    def on_connect(client, userdata, flags, rc):
        """Callback for MQTT connection."""
        if rc == 0:
            print(f"Connected to MQTT broker {broker}:{port}")
            client.subscribe(topic)
        else:
            print(f"Failed to connect to MQTT broker: {rc}")
    
    def on_message(client, userdata, msg):
        """Callback for MQTT messages."""
        try:
            # Parse message
            payload = msg.payload.decode('utf-8')
            
            # Try to parse as JSON
            try:
                data = json.loads(payload)
            except json.JSONDecodeError:
                data = {"value": payload}
            
            # Add metadata
            data["topic"] = msg.topic
            data["timestamp"] = datetime.now()
            data["qos"] = msg.qos
            
            # Apply transformation if provided
            if transform:
                data = transform(data)
            
            # Add to buffer and update DataFrame
            with lock:
                message_buffer.append(data)
                df = pd.DataFrame(list(message_buffer))
                rx_df.update(df)
                
        except Exception as e:
            print(f"Error processing MQTT message: {e}")
    
    # Create MQTT client
    client = mqtt.Client()
    
    # Set credentials if provided
    if username and password:
        client.username_pw_set(username, password)
    
    # Set callbacks
    client.on_connect = on_connect
    client.on_message = on_message
    
    # Connect and start loop in background
    client.connect(broker, port, 60)
    client.loop_start()
    
    # Store client reference
    rx_df._mqtt_client = client
    
    return rx_df


def from_websocket(url: str,
                   max_buffer: int = 1000,
                   transform: Optional[Callable] = None,
                   reconnect: bool = True) -> RxDataFrame:
    """Create RxDataFrame from WebSocket stream.
    
    Args:
        url: WebSocket URL (ws:// or wss://)
        max_buffer: Maximum number of messages to buffer
        transform: Optional function to transform messages
        reconnect: Whether to reconnect on disconnect
        
    Returns:
        RxDataFrame that updates with WebSocket messages
    """
    try:
        import websocket
    except ImportError:
        raise ImportError("websocket-client required for WebSocket support. Install with: pip install websocket-client")
    
    # Create DataFrame with buffer
    rx_df = RxDataFrame()
    message_buffer = deque(maxlen=max_buffer)
    lock = threading.Lock()
    
    def on_message(ws, message):
        """Handle incoming WebSocket messages."""
        try:
            # Try to parse as JSON
            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                data = {"message": message}
            
            # Add timestamp if not present
            if "timestamp" not in data:
                data["timestamp"] = datetime.now()
            
            # Apply transformation if provided
            if transform:
                data = transform(data)
            
            # Add to buffer and update DataFrame
            with lock:
                message_buffer.append(data)
                df = pd.DataFrame(list(message_buffer))
                rx_df.update(df)
                
        except Exception as e:
            print(f"Error processing WebSocket message: {e}")
    
    def on_error(ws, error):
        """Handle WebSocket errors."""
        print(f"WebSocket error: {error}")
    
    def on_close(ws):
        """Handle WebSocket close."""
        print("WebSocket connection closed")
        if reconnect:
            print("Attempting to reconnect...")
            threading.Timer(5.0, connect).start()
    
    def on_open(ws):
        """Handle WebSocket open."""
        print(f"Connected to WebSocket: {url}")
    
    def connect():
        """Connect to WebSocket."""
        ws = websocket.WebSocketApp(
            url,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
            on_open=on_open
        )
        
        # Store reference
        rx_df._websocket = ws
        
        # Run in separate thread
        thread = threading.Thread(target=ws.run_forever)
        thread.daemon = True
        thread.start()
    
    # Initial connection
    connect()
    
    return rx_df
