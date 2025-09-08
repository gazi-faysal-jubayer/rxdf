# Contributing to rxdf

Please see our detailed contributing guide in the [documentation](https://gazi-faysal-jubayer.github.io/rxdf/contributing).

## Quick Start for Contributors

1. **Fork and clone the repository**
   ```bash
   git clone https://github.com/gazi-faysal-jubayer/rxdf.git
   cd rxdf
   ```

2. **Set up development environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -e ".[dev,ml,iot]"
   ```

3. **Run tests**
   ```bash
   pytest
   ```

4. **Format code**
   ```bash
   black rxdf tests examples
   flake8 rxdf tests examples
   ```

5. **Submit a pull request**

For detailed guidelines, please refer to the [full contributing guide](https://gazi-faysal-jubayer.github.io/rxdf/contributing).

## Code of Conduct

We are committed to providing a welcoming and inclusive environment. Please treat everyone with respect and kindness.

## Getting Help

- 📖 [Documentation](https://gazi-faysal-jubayer.github.io/rxdf)
- 🐛 [Report Issues](https://github.com/gazi-faysal-jubayer/rxdf/issues)
- 💬 [Discussions](https://github.com/gazi-faysal-jubayer/rxdf/discussions)

Thank you for contributing to rxdf! 🚀
