"""Dashboard for multiple reactive visualizations."""
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import dash
from dash import dcc, html
from dash.dependencies import Input, Output
import threading
from typing import List, Dict, Any, Optional, Tuple
import pandas as pd


class Dashboard:
    """Reactive dashboard with multiple plots."""
    
    def __init__(self, title: str = "Reactive Dashboard", 
                 refresh_interval: int = 1000):
        """Initialize dashboard.
        
        Args:
            title: Dashboard title
            refresh_interval: Update interval in milliseconds
        """
        self.title = title
        self.refresh_interval = refresh_interval
        self.plots: List[Dict[str, Any]] = []
        self.rx_dataframes: Dict[str, Any] = {}
        self._app = None
        self._thread = None
        
    def add_plot(self, rx_df, plot_id: str, x: str, y: str, 
                 kind: str = "line", **kwargs):
        """Add a plot to the dashboard.
        
        Args:
            rx_df: RxDataFrame to plot
            plot_id: Unique identifier for the plot
            x: Column name for x-axis
            y: Column name for y-axis
            kind: Plot type
            **kwargs: Additional plot arguments
        """
        self.plots.append({
            'id': plot_id,
            'rx_df': rx_df,
            'x': x,
            'y': y,
            'kind': kind,
            'kwargs': kwargs
        })
        self.rx_dataframes[plot_id] = rx_df
        
    def _create_app(self):
        """Create Dash application."""
        self._app = dash.Dash(__name__)
        
        # Create layout
        plot_divs = []
        for plot in self.plots:
            plot_divs.append(
                html.Div([
                    dcc.Graph(id=plot['id']),
                ], style={'width': '48%', 'display': 'inline-block'})
            )
            
        self._app.layout = html.Div([
            html.H1(self.title),
            html.Div(id='live-update-text'),
            dcc.Interval(
                id='interval-component',
                interval=self.refresh_interval,
                n_intervals=0
            ),
            html.Div(plot_divs)
        ])
        
        # Create callbacks for each plot
        for plot in self.plots:
            self._create_plot_callback(plot)
            
    def _create_plot_callback(self, plot_config: Dict[str, Any]):
        """Create callback for a single plot."""
        plot_id = plot_config['id']
        
        @self._app.callback(
            Output(plot_id, 'figure'),
            Input('interval-component', 'n_intervals')
        )
        def update_plot(n):
            rx_df = self.rx_dataframes[plot_id]
            df = rx_df.df
            
            if plot_config['kind'] == 'line':
                fig = go.Figure()
                fig.add_trace(go.Scatter(
                    x=df[plot_config['x']],
                    y=df[plot_config['y']],
                    mode='lines',
                    name=plot_config['y'],
                    **plot_config['kwargs']
                ))
                
            elif plot_config['kind'] == 'scatter':
                fig = go.Figure()
                fig.add_trace(go.Scatter(
                    x=df[plot_config['x']],
                    y=df[plot_config['y']],
                    mode='markers',
                    name=plot_config['y'],
                    **plot_config['kwargs']
                ))
                
            elif plot_config['kind'] == 'bar':
                fig = go.Figure()
                fig.add_trace(go.Bar(
                    x=df[plot_config['x']],
                    y=df[plot_config['y']],
                    name=plot_config['y'],
                    **plot_config['kwargs']
                ))
                
            elif plot_config['kind'] == 'histogram':
                fig = go.Figure()
                fig.add_trace(go.Histogram(
                    x=df[plot_config['y']],
                    name=plot_config['y'],
                    **plot_config['kwargs']
                ))
                
            fig.update_layout(
                title=plot_config.get('kwargs', {}).get('title', plot_id),
                xaxis_title=plot_config['x'],
                yaxis_title=plot_config['y']
            )
            
            return fig
            
    def show(self, port: int = 8050, debug: bool = False, 
             threaded: bool = True):
        """Launch the dashboard.
        
        Args:
            port: Port to run dashboard on
            debug: Enable debug mode
            threaded: Run in separate thread
        """
        if not self.plots:
            raise ValueError("No plots added to dashboard")
            
        self._create_app()
        
        if threaded:
            self._thread = threading.Thread(
                target=lambda: self._app.run_server(
                    debug=debug, 
                    port=port, 
                    use_reloader=False
                )
            )
            self._thread.daemon = True
            self._thread.start()
            print(f"Dashboard running at http://localhost:{port}")
        else:
            self._app.run_server(debug=debug, port=port)
            
    def stop(self):
        """Stop the dashboard."""
        # Dash doesn't have a clean shutdown method
        # In production, you'd want to use a proper web server
        pass
