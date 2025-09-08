rxdf: Reactive DataFrames for Python
====================================

.. image:: https://img.shields.io/badge/python-3.8+-blue.svg
   :target: https://www.python.org/downloads/
   :alt: Python 3.8+

.. image:: https://img.shields.io/badge/License-MIT-yellow.svg
   :target: https://opensource.org/licenses/MIT
   :alt: MIT License

**rxdf** brings reactive programming to data science in Python. It provides **Reactive DataFrames** that automatically propagate changes through your data pipeline, enabling real-time analytics, live visualizations, and streaming machine learning.

🚀 Key Features
---------------

- **🔄 Reactive DataFrames**: DataFrames that automatically update when source data changes
- **📡 Live Data Sources**: Built-in connectors for CSV watching, SQL polling, APIs, MQTT, and WebSockets
- **⚡ Reactive Operators**: Familiar pandas-like operations that maintain reactivity
- **📈 Live Visualizations**: Auto-updating plots with Plotly integration
- **🤖 ML Pipelines**: Automatic model retraining and anomaly detection
- **🎯 Event System**: Callbacks and alerts for data-driven automation
- **🏃 High Performance**: Lazy evaluation and delta updates for efficiency

📦 Installation
---------------

.. code-block:: bash

    pip install rxdf

For additional features:

.. code-block:: bash

    pip install rxdf[ml]      # Machine learning support
    pip install rxdf[iot]     # IoT/MQTT support
    pip install rxdf[dev]     # Development tools

🎯 Quick Start
--------------

.. code-block:: python

    from rxdf import RxDataFrame
    import pandas as pd

    # Create a reactive DataFrame
    rx_df = RxDataFrame({
        'timestamp': pd.date_range('2024-01-01', periods=5, freq='H'),
        'temperature': [20, 21, 23, 22, 24],
        'humidity': [45, 47, 52, 48, 46]
    })

    # Create reactive transformations
    hot_hours = rx_df.filter(lambda df: df['temperature'] > 22)
    stats = rx_df.rolling(window=3).mean()

    # Set up alerts
    rx_df.alert(
        condition=lambda df: df['temperature'].max() > 25,
        action=lambda df: print(f"🔥 High temperature: {df['temperature'].max()}°C")
    )

    # Updates propagate automatically!
    rx_df.update(new_data)  # hot_hours and stats update automatically

📚 Documentation
----------------

.. toctree::
   :maxdepth: 2
   :caption: Contents:

   getting_started
   api_reference
   examples
   advanced_topics
   contributing

Core Components
---------------

.. toctree::
   :maxdepth: 1

   core/reactive_dataframe
   core/data_sources
   core/operators
   core/visualization
   core/ml_pipelines

Examples
--------

.. toctree::
   :maxdepth: 1

   examples/basic_usage
   examples/live_visualization
   examples/ml_pipelines
   examples/iot_monitoring

API Reference
-------------

.. toctree::
   :maxdepth: 2

   api/core
   api/sources
   api/operators
   api/visualization
   api/ml

Indices and tables
==================

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
