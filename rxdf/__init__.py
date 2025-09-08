"""
rxdf: Reactive DataFrames for Python

A powerful library for reactive data manipulation and live analytics
with a pandas-like API.
"""

__version__ = "0.1.0"

from rxdf.core.frame import RxDataFrame
from rxdf.core.series import RxSeries
try:
    from rxdf.sources import (
        from_csv,
        from_sql,
        from_api,
        from_mqtt,
        from_websocket,
    )
except ImportError as e:
    # Handle optional dependencies gracefully
    print(f"Warning: Some source connectors unavailable: {e}")
from rxdf.visualization import Dashboard

__all__ = [
    "RxDataFrame",
    "RxSeries",
    "from_csv",
    "from_sql",
    "from_api",
    "from_mqtt",
    "from_websocket",
    "Dashboard",
]
