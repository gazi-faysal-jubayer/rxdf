"""Setup configuration for rxdf package."""
from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="rxdf",
    version="0.1.0",
    author="rxdf Contributors",
    author_email="info@rxdf.io",
    description="Reactive DataFrames for Python - Live data analytics with pandas-like API",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/gazi-faysal-jubayer/rxdf",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Intended Audience :: Science/Research",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Topic :: Scientific/Engineering :: Information Analysis",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
    python_requires=">=3.8",
    install_requires=[
        "pandas>=1.3.0",
        "numpy>=1.21.0",
        "plotly>=5.0.0",
        "watchdog>=2.1.0",
        "sqlalchemy>=1.4.0",
        "requests>=2.26.0",
        "pytz>=2021.3",
        "python-dateutil>=2.8.0",
    ],
    extras_require={
        "dev": [
            "pytest>=6.2.0",
            "pytest-asyncio>=0.18.0",
            "black>=21.9b0",
            "flake8>=4.0.0",
            "mypy>=0.910",
            "sphinx>=4.2.0",
            "sphinx-rtd-theme>=1.0.0",
        ],
        "ml": [
            "scikit-learn>=1.0.0",
            "torch>=1.10.0",
            "tensorflow>=2.7.0",
        ],
        "iot": [
            "paho-mqtt>=1.6.0",
            "websocket-client>=1.2.0",
        ],
        "performance": [
            "polars>=0.14.0",
            "dask[complete]>=2021.10.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "rxdf=rxdf.cli:main",
        ],
    },
)
