"""Project exception hierarchy.

Catch ``ProjectError`` to handle any error this package raises on purpose.
Add one subclass per failure kind (e.g. ``SourceError``, ``LoadError``).
"""


class ProjectError(Exception):
    """Base class for errors raised by this project."""


class ConfigError(ProjectError):
    """Settings are missing or invalid."""


class SourceError(ProjectError):
    """A source API request failed or returned an unexpected response."""


class JobError(ProjectError):
    """The Databricks job was not found, failed or ran too long."""


class RateLimitError(SourceError):
    """The API's request limit is used up; a quick retry cannot succeed."""
