"""Reactive plotting with Plotly."""
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import plotly.express as px
from typing import Optional, Dict, Any, List, Union
import threading
from IPython.display import display
import pandas as pd


class ReactivePlot:
    """A reactive plot that updates automatically."""
    
    def __init__(self, rx_df, x: str, y: Union[str, List[str]], 
                 kind: str = "line", **kwargs):
        self.rx_df = rx_df
        self.x = x
        self.y = y if isinstance(y, list) else [y]
        self.kind = kind
        self.kwargs = kwargs
        
        # Create initial figure
        self.figure = self._create_figure()
        
        # For Jupyter notebook support
        self._widget = None
        self._lock = threading.Lock()
        
        # Subscribe to updates
        self.subscription = rx_df.on_update(self._update_plot)
        
    def _create_figure(self) -> go.Figure:
        """Create the initial Plotly figure."""
        df = self.rx_df.df
        
        if self.kind == "line":
            fig = go.Figure()
            for y_col in self.y:
                fig.add_trace(go.Scatter(
                    x=df[self.x],
                    y=df[y_col],
                    mode='lines',
                    name=y_col,
                    **self.kwargs
                ))
                
        elif self.kind == "scatter":
            fig = go.Figure()
            for y_col in self.y:
                fig.add_trace(go.Scatter(
                    x=df[self.x],
                    y=df[y_col],
                    mode='markers',
                    name=y_col,
                    **self.kwargs
                ))
                
        elif self.kind == "bar":
            fig = go.Figure()
            for y_col in self.y:
                fig.add_trace(go.Bar(
                    x=df[self.x],
                    y=df[y_col],
                    name=y_col,
                    **self.kwargs
                ))
                
        elif self.kind == "histogram":
            fig = go.Figure()
            for col in self.y:
                fig.add_trace(go.Histogram(
                    x=df[col],
                    name=col,
                    **self.kwargs
                ))
                
        else:
            raise ValueError(f"Unsupported plot kind: {self.kind}")
            
        # Update layout
        fig.update_layout(
            title=self.kwargs.get('title', f'{self.kind.title()} Plot'),
            xaxis_title=self.x,
            yaxis_title=', '.join(self.y) if len(self.y) == 1 else 'Value',
            hovermode='x unified',
            showlegend=len(self.y) > 1
        )
        
        return fig
        
    def _update_plot(self, df: pd.DataFrame):
        """Update the plot with new data."""
        with self._lock:
            # Update data for each trace
            for i, y_col in enumerate(self.y):
                self.figure.data[i].x = df[self.x]
                self.figure.data[i].y = df[y_col]
                
            # Update widget if in Jupyter
            if self._widget:
                with self._widget.batch_update():
                    for i, y_col in enumerate(self.y):
                        self._widget.data[i].x = df[self.x]
                        self._widget.data[i].y = df[y_col]
                        
    def show(self, mode: str = "browser"):
        """Display the plot.
        
        Args:
            mode: Display mode - "browser", "notebook", or "dash"
        """
        if mode == "notebook":
            try:
                # Try to use FigureWidget for Jupyter
                import plotly.graph_objects as go
                self._widget = go.FigureWidget(self.figure)
                display(self._widget)
            except:
                # Fallback to static display
                self.figure.show()
        else:
            self.figure.show()
            
    def stop(self):
        """Stop updates."""
        if self.subscription:
            self.subscription.unsubscribe()


def plot_extension(self, x: str, y: Union[str, List[str]], 
                   kind: str = "line", **kwargs) -> ReactivePlot:
    """Add reactive plotting method to RxDataFrame.
    
    Args:
        x: Column name for x-axis
        y: Column name(s) for y-axis
        kind: Plot type - "line", "scatter", "bar", "histogram"
        **kwargs: Additional arguments passed to Plotly
        
    Returns:
        ReactivePlot object
    """
    return ReactivePlot(self, x, y, kind, **kwargs)


# Monkey-patch the plot method onto RxDataFrame
from ..core import RxDataFrame
RxDataFrame.plot = plot_extension
