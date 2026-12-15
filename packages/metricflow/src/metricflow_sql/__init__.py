"""Core SQL library for MetricFlow."""

from importlib import metadata

__all__ = ["__version__"]

# The installed package's, which a release sets from its tag.
__version__ = metadata.version("metricflow-sql")
