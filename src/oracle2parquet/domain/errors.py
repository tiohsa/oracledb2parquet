"""Domain errors for oracle2parquet."""


class DomainError(Exception):
    """Base class for all domain-level invariant violations."""


class UnsupportedOracleTypeError(DomainError):
    """Raised when an Oracle column uses a type disallowed by SPEC.md."""


class InvalidTableNameError(DomainError):
    """Raised when a table identifier is empty or malformed."""
