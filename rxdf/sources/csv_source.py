"""CSV file source with live watching capabilities."""
import pandas as pd
from pathlib import Path
from typing import Optional, Dict, Any
import threading
import time

from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler, FileModifiedEvent

from ..core import RxDataFrame


class CSVWatcher(FileSystemEventHandler):
    """Watches CSV files for changes and updates RxDataFrame."""
    
    def __init__(self, file_path: str, rx_df: RxDataFrame, read_kwargs: Dict[str, Any]):
        self.file_path = Path(file_path).absolute()
        self.rx_df = rx_df
        self.read_kwargs = read_kwargs
        self._lock = threading.Lock()
        self._last_modified = 0
        
    def on_modified(self, event):
        """Handle file modification events."""
        if not isinstance(event, FileModifiedEvent):
            return
            
        if Path(event.src_path).absolute() == self.file_path:
            # Debounce rapid changes
            current_time = time.time()
            if current_time - self._last_modified < 0.5:
                return
                
            self._last_modified = current_time
            self._reload_data()
            
    def _reload_data(self):
        """Reload data from CSV file."""
        with self._lock:
            try:
                df = pd.read_csv(self.file_path, **self.read_kwargs)
                self.rx_df.update(df)
                print(f"Reloaded data from {self.file_path}")
            except Exception as e:
                print(f"Error reloading CSV: {e}")


def from_csv(file_path: str, watch: bool = False, **kwargs) -> RxDataFrame:
    """Create RxDataFrame from CSV file with optional live watching.
    
    Args:
        file_path: Path to CSV file
        watch: If True, watch file for changes and auto-reload
        **kwargs: Arguments passed to pandas read_csv
        
    Returns:
        RxDataFrame with CSV data
    """
    # Read initial data
    df = pd.read_csv(file_path, **kwargs)
    rx_df = RxDataFrame(df)
    
    if watch:
        # Set up file watcher
        watcher = CSVWatcher(file_path, rx_df, kwargs)
        observer = Observer()
        
        # Watch the directory containing the file
        watch_dir = Path(file_path).parent
        observer.schedule(watcher, str(watch_dir), recursive=False)
        
        # Start watching in background thread
        observer.start()
        
        # Store observer reference to prevent garbage collection
        rx_df._csv_observer = observer
        
        print(f"Watching {file_path} for changes...")
        
    return rx_df
