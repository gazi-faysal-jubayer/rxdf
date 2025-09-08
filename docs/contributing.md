# Contributing to rxdf

Thank you for your interest in contributing to rxdf! This guide will help you get started with contributing to the project.

## Getting Started

### Development Environment Setup

1. **Fork and Clone the Repository**
   ```bash
   git clone https://github.com/gazi-faysal-jubayer/rxdf.git
   cd rxdf
   ```

2. **Create a Virtual Environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install Development Dependencies**
   ```bash
   pip install -e ".[dev,ml,iot]"
   ```

4. **Install Pre-commit Hooks**
   ```bash
   pre-commit install
   ```

### Project Structure

```
rxdf/
├── rxdf/                    # Main package
│   ├── core/               # Core reactive components
│   ├── sources/            # Data source connectors
│   ├── operators/          # Additional operators
│   ├── visualization/      # Plotting and dashboards
│   ├── ml/                 # Machine learning components
│   └── cli.py             # Command-line interface
├── tests/                  # Test suite
├── examples/               # Example scripts
├── docs/                   # Documentation
└── benchmarks/             # Performance benchmarks
```

## Contributing Guidelines

### Code Style

We use the following tools to maintain code quality:

- **Black** for code formatting
- **Flake8** for linting
- **MyPy** for type checking
- **isort** for import sorting

Run all checks:
```bash
# Format code
black rxdf tests examples

# Check linting
flake8 rxdf tests examples

# Type checking
mypy rxdf

# Sort imports
isort rxdf tests examples
```

### Coding Standards

1. **Type Hints**: All public functions should have type hints
   ```python
   def process_data(df: pd.DataFrame, threshold: float) -> pd.DataFrame:
       """Process data with given threshold."""
       return df[df['value'] > threshold]
   ```

2. **Docstrings**: Use Google-style docstrings
   ```python
   def reactive_filter(rx_df: RxDataFrame, condition: Callable) -> RxDataFrame:
       """Filter reactive DataFrame based on condition.
       
       Args:
           rx_df: Source reactive DataFrame
           condition: Function that returns boolean mask
           
       Returns:
           Filtered reactive DataFrame
           
       Example:
           >>> filtered = reactive_filter(rx_df, lambda df: df['value'] > 10)
       """
   ```

3. **Error Handling**: Provide meaningful error messages
   ```python
   if not isinstance(rx_df, RxDataFrame):
       raise TypeError(f"Expected RxDataFrame, got {type(rx_df)}")
   ```

4. **Performance**: Consider performance implications
   ```python
   # Good: Lazy evaluation
   def expensive_operation(df):
       # Only compute when needed
       return df.pipe(complex_transformation)
   
   # Avoid: Eager computation in constructors
   ```

### Testing

#### Running Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=rxdf --cov-report=html

# Run specific test file
pytest tests/test_core.py

# Run tests matching pattern
pytest -k "test_reactive"
```

#### Writing Tests

1. **Unit Tests**: Test individual components
   ```python
   def test_filter_operation():
       """Test that filter operation works correctly."""
       rx_df = RxDataFrame({'value': [1, 2, 3, 4, 5]})
       filtered = rx_df.filter(lambda df: df['value'] > 3)
       
       assert len(filtered.df) == 2
       assert list(filtered.df['value']) == [4, 5]
   ```

2. **Integration Tests**: Test component interactions
   ```python
   def test_pipeline_integration():
       """Test complete reactive pipeline."""
       rx_df = RxDataFrame(test_data)
       
       result = (rx_df
           .filter(lambda df: df['value'] > 0)
           .map(lambda df: df.assign(doubled=df['value'] * 2))
           .groupby('category').agg({'doubled': 'sum'}))
       
       # Verify pipeline behavior
       assert len(result.df) > 0
   ```

3. **Mock External Dependencies**: Use mocks for external services
   ```python
   @patch('requests.get')
   def test_api_source(mock_get):
       """Test API data source with mocked requests."""
       mock_response = Mock()
       mock_response.json.return_value = [{'value': 1}]
       mock_get.return_value = mock_response
       
       rx_api = from_api("https://test.com/api")
       assert len(rx_api.df) == 1
   ```

#### Test Categories

- **Unit Tests**: `tests/unit/`
- **Integration Tests**: `tests/integration/`
- **Performance Tests**: `tests/performance/`
- **Examples Tests**: `tests/examples/`

### Documentation

#### Building Documentation

```bash
cd docs
make html
open _build/html/index.html
```

#### Documentation Standards

1. **API Documentation**: Auto-generated from docstrings
2. **User Guides**: Written in Markdown
3. **Examples**: Executable examples with explanations
4. **Type Information**: Include type hints in documentation

#### Adding New Documentation

1. **API Changes**: Update docstrings and type hints
2. **New Features**: Add to user guide and examples
3. **Breaking Changes**: Update migration guide

### Submitting Changes

#### Pull Request Process

1. **Create a Branch**
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Make Changes**
   - Write code following style guidelines
   - Add tests for new functionality
   - Update documentation

3. **Run Quality Checks**
   ```bash
   # Run all checks
   make check-all
   
   # Or run individually
   black --check rxdf tests examples
   flake8 rxdf tests examples
   mypy rxdf
   pytest
   ```

4. **Commit Changes**
   ```bash
   git add .
   git commit -m "Add feature: your feature description"
   ```

5. **Push and Create PR**
   ```bash
   git push origin feature/your-feature-name
   ```
   
   Then create a pull request on GitHub.

#### Pull Request Guidelines

1. **Title**: Use descriptive title
   - Good: "Add support for WebSocket data sources"
   - Bad: "Fix bug"

2. **Description**: Include:
   - What changes were made
   - Why the changes were necessary
   - How to test the changes
   - Any breaking changes

3. **Tests**: Ensure all tests pass and add new tests for new functionality

4. **Documentation**: Update relevant documentation

5. **Changelog**: Add entry to `CHANGELOG.md` if applicable

### Issue Reporting

#### Bug Reports

Use the bug report template and include:

1. **Environment Information**
   - Python version
   - rxdf version
   - Operating system
   - Dependency versions

2. **Reproduction Steps**
   - Minimal code example
   - Expected behavior
   - Actual behavior
   - Error messages

3. **Additional Context**
   - Stack trace
   - Relevant logs
   - Screenshots if applicable

#### Feature Requests

Include:

1. **Use Case**: Describe the problem you're trying to solve
2. **Proposed Solution**: How you envision the feature working
3. **Alternatives**: Other approaches you've considered
4. **Examples**: Code examples of how it would be used

### Development Workflow

#### Adding New Features

1. **Discussion**: Open an issue to discuss the feature
2. **Design**: Consider API design and implementation approach
3. **Implementation**: Write code following guidelines
4. **Testing**: Comprehensive test coverage
5. **Documentation**: Update docs and examples
6. **Review**: Submit PR for review

#### Bug Fixes

1. **Reproduce**: Create test case that reproduces the bug
2. **Fix**: Implement the fix
3. **Verify**: Ensure test passes and doesn't break existing functionality
4. **Document**: Update changelog if significant

#### Performance Improvements

1. **Benchmark**: Establish baseline performance
2. **Profile**: Identify bottlenecks
3. **Optimize**: Implement improvements
4. **Measure**: Verify performance gains
5. **Test**: Ensure correctness is maintained

### Release Process

#### Version Numbering

We follow [Semantic Versioning](https://semver.org/):

- **MAJOR**: Incompatible API changes
- **MINOR**: Backward-compatible new features
- **PATCH**: Backward-compatible bug fixes

#### Release Checklist

1. Update version numbers
2. Update changelog
3. Run full test suite
4. Build and test distribution
5. Create release tag
6. Publish to PyPI
7. Update documentation

### Getting Help

#### Communication Channels

- **GitHub Issues**: Bug reports and feature requests
- **GitHub Discussions**: General questions and ideas
- **Documentation**: Comprehensive guides and API reference

#### Mentorship

New contributors are welcome! We're happy to help you get started:

1. Look for issues labeled "good first issue"
2. Ask questions in GitHub Discussions
3. Request guidance on implementation approaches

### Code of Conduct

We are committed to providing a welcoming and inclusive environment. Please:

1. **Be Respectful**: Treat everyone with respect and kindness
2. **Be Inclusive**: Welcome people of all backgrounds and experience levels
3. **Be Collaborative**: Work together to solve problems
4. **Be Patient**: Help others learn and grow

#### Reporting Issues

If you experience or witness unacceptable behavior, please report it to the project maintainers.

### Recognition

Contributors are recognized in:

1. **CONTRIBUTORS.md**: List of all contributors
2. **Release Notes**: Acknowledgment of significant contributions
3. **Documentation**: Author attribution where appropriate

### Advanced Contributing

#### Performance Benchmarking

```bash
# Run performance benchmarks
python benchmarks/benchmark_core.py

# Profile memory usage
python benchmarks/memory_profile.py

# Generate performance report
python benchmarks/generate_report.py
```

#### Custom Operators

When adding new operators:

1. Follow the reactive pattern
2. Ensure thread safety
3. Add comprehensive tests
4. Include performance considerations
5. Document with examples

#### Data Source Connectors

When adding new data sources:

1. Inherit from appropriate base class
2. Handle connection failures gracefully
3. Implement retry logic
4. Add configuration options
5. Test with various scenarios

### Frequently Asked Questions

**Q: How do I add a new data source?**
A: See the `sources/` directory for examples. Inherit from the base source class and implement required methods.

**Q: Can I contribute examples?**
A: Absolutely! Examples are very valuable. Add them to the `examples/` directory with documentation.

**Q: How do I optimize performance?**
A: Profile first, then optimize. Consider lazy evaluation, caching, and efficient data structures.

**Q: What about breaking changes?**
A: Discuss major changes in an issue first. Follow deprecation process for breaking changes.

Thank you for contributing to rxdf! Your contributions help make reactive data analysis accessible to everyone. 🚀
