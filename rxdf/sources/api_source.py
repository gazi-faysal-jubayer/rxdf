"""API/REST endpoint source with live polling."""
import pandas as pd
import requests
from typing import Optional, Dict, Any, Callable, Union
import threading
import time
import json

from ..core import RxDataFrame


class APIPoller(threading.Thread):
    """Polls API endpoints for updates."""
    
    def __init__(self, url: str, rx_df: RxDataFrame, poll_interval: float = 5.0,
                 headers: Optional[Dict[str, str]] = None,
                 params: Optional[Dict[str, Any]] = None,
                 json_path: Optional[str] = None,
                 transform: Optional[Callable] = None):
        super().__init__(daemon=True)
        self.url = url
        self.rx_df = rx_df
        self.poll_interval = poll_interval
        self.headers = headers or {}
        self.params = params or {}
        self.json_path = json_path
        self.transform = transform
        self._stop_event = threading.Event()
        self._last_data_hash = None
        
    def run(self):
        """Run the polling loop."""
        while not self._stop_event.is_set():
            try:
                # Make API request
                response = requests.get(
                    self.url,
                    headers=self.headers,
                    params=self.params,
                    timeout=30
                )
                response.raise_for_status()
                
                # Parse JSON response
                data = response.json()
                
                # Extract data from JSON path if specified
                if self.json_path:
                    for key in self.json_path.split('.'):
                        data = data[key]
                
                # Convert to DataFrame
                if isinstance(data, list):
                    df = pd.DataFrame(data)
                elif isinstance(data, dict):
                    # Handle single record
                    df = pd.DataFrame([data])
                else:
                    raise ValueError(f"Unsupported data format: {type(data)}")
                
                # Apply transformation if provided
                if self.transform:
                    df = self.transform(df)
                
                # Check if data has changed
                data_hash = str(df.to_dict())
                if data_hash != self._last_data_hash:
                    self._last_data_hash = data_hash
                    self.rx_df.update(df)
                    print(f"API data updated: {len(df)} rows from {self.url}")
                    
            except Exception as e:
                print(f"Error polling API: {e}")
                
            # Wait for next poll
            self._stop_event.wait(self.poll_interval)
            
    def stop(self):
        """Stop the polling thread."""
        self._stop_event.set()


def from_api(url: str,
             poll_interval: Optional[float] = 5.0,
             headers: Optional[Dict[str, str]] = None,
             params: Optional[Dict[str, Any]] = None,
             json_path: Optional[str] = None,
             transform: Optional[Callable[[pd.DataFrame], pd.DataFrame]] = None) -> RxDataFrame:
    """Create RxDataFrame from API endpoint with live polling.
    
    Args:
        url: API endpoint URL
        poll_interval: Poll interval in seconds (None for single fetch)
        headers: HTTP headers to include in requests
        params: Query parameters
        json_path: Path to data in JSON response (e.g., "data.items")
        transform: Optional function to transform data after loading
        
    Returns:
        RxDataFrame with API data
    """
    # Create empty DataFrame initially
    rx_df = RxDataFrame()
    
    # Create and start poller
    poller = APIPoller(
        url=url,
        rx_df=rx_df,
        poll_interval=poll_interval if poll_interval else float('inf'),
        headers=headers,
        params=params,
        json_path=json_path,
        transform=transform
    )
    
    if poll_interval:
        poller.start()
        rx_df._api_poller = poller
        print(f"Polling API {url} every {poll_interval} seconds...")
    else:
        # Single fetch
        poller.run()
        
    return rx_df
