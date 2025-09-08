"""Command-line interface for rxdf."""
import argparse
import sys


def main():
    """Main CLI entry point."""
    parser = argparse.ArgumentParser(
        description="rxdf - Reactive DataFrames for Python"
    )
    
    parser.add_argument(
        "--version",
        action="store_true",
        help="Show version information"
    )
    
    parser.add_argument(
        "--example",
        choices=["basic", "visualization", "ml", "iot"],
        help="Run an example"
    )
    
    args = parser.parse_args()
    
    if args.version:
        from rxdf import __version__
        print(f"rxdf version {__version__}")
        sys.exit(0)
        
    if args.example:
        if args.example == "basic":
            from examples.basic_usage import basic_reactive_dataframe
            basic_reactive_dataframe()
        elif args.example == "visualization":
            from examples.reactive_visualization import live_plot_example
            live_plot_example()
        elif args.example == "ml":
            from examples.ml_pipeline_example import basic_ml_pipeline
            basic_ml_pipeline()
        elif args.example == "iot":
            from examples.iot_monitoring import iot_sensor_monitoring
            iot_sensor_monitoring()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
