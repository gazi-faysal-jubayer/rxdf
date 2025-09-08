"""SQL database source with live polling."""
import pandas as pd
from typing import Union, Optional, Callable
import threading
import time
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from ..core import RxDataFrame


class SQLPoller(threading.Thread):
    """Polls SQL database for updates."""
    
    def __init__(self, query: str, engine: Engine, rx_df: RxDataFrame, 
                 poll_interval: float = 5.0, transform: Optional[Callable] = None):
        super().__init__(daemon=True)
        self.query = query
        self.engine = engine
        self.rx_df = rx_df
        self.poll_interval = poll_interval
        self.transform = transform
        self._stop_event = threading.Event()
        self._last_hash = None
        
    def run(self):
        """Run the polling loop."""
        while not self._stop_event.is_set():
            try:
                # Execute query
                df = pd.read_sql(self.query, self.engine)
                
                # Apply transformation if provided
                if self.transform:
                    df = self.transform(df)
                
                # Check if data has changed (simple hash comparison)
                data_hash = pd.util.hash_pandas_object(df).sum()
                if data_hash != self._last_hash:
                    self._last_hash = data_hash
                    self.rx_df.update(df)
                    print(f"SQL data updated: {len(df)} rows")
                    
            except Exception as e:
                print(f"Error polling SQL: {e}")
                
            # Wait for next poll
            self._stop_event.wait(self.poll_interval)
            
    def stop(self):
        """Stop the polling thread."""
        self._stop_event.set()


def from_sql(query: str, 
             connection: Union[str, Engine],
             poll_interval: Optional[float] = None,
             transform: Optional[Callable[[pd.DataFrame], pd.DataFrame]] = None,
             **kwargs) -> RxDataFrame:
    """Create RxDataFrame from SQL query with optional live polling.
    
    Args:
        query: SQL query to execute
        connection: Database connection string or SQLAlchemy engine
        poll_interval: If provided, poll database at this interval (seconds)
        transform: Optional function to transform data after loading
        **kwargs: Additional arguments passed to pandas read_sql
        
    Returns:
        RxDataFrame with SQL query results
    """
    # Create engine if connection string provided
    if isinstance(connection, str):
        engine = create_engine(connection)
    else:
        engine = connection
        
    # Read initial data
    df = pd.read_sql(query, engine, **kwargs)
    
    # Apply transformation if provided
    if transform:
        df = transform(df)
        
    rx_df = RxDataFrame(df)
    
    if poll_interval:
        # Start polling thread
        poller = SQLPoller(query, engine, rx_df, poll_interval, transform)
        poller.start()
        
        # Store poller reference
        rx_df._sql_poller = poller
        
        print(f"Polling SQL every {poll_interval} seconds...")
        
    return rx_df
