"""Domain errors for oracle2parquet."""


class DomainError(Exception):
    """Base class for all domain-level invariant violations."""


class UnsupportedOracleTypeError(DomainError):
    """Raised when an Oracle column uses a type disallowed by SPEC.md."""


class InvalidTableNameError(DomainError):
    """Raised when a table identifier is empty or malformed."""


class ConfigurationError(DomainError):
    """Raised when TOML configuration or environment credentials are invalid."""


class MaxChunksExceededError(DomainError):
    """Raised when a chunked table plan exceeds the configured max_chunks limit."""


class ConfigHashMismatchError(DomainError):
    """Raised on Resume when table configuration differs from persisted state."""


class RowCountMismatchError(DomainError):
    """Raised when Parquet footer row count does not match fetched row count."""


class DiskSpaceExhaustedError(DomainError):
    """Raised when free disk space falls below the configured safety threshold."""


class ExtractionAbortedError(DomainError):
    """Raised when extraction is aborted by a graceful stop signal."""


class TransientOracleError(DomainError):
    """Raised for retryable transient Oracle/network errors."""


class PermanentOracleError(DomainError):
    """Raised for non-retryable Oracle errors or data conversion failures."""
