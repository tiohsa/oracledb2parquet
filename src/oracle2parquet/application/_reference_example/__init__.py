"""Golden reference feature: public contract only."""

from oracle2parquet.application._reference_example.internal.validate_table import (
    ValidateTableInput,
    ValidateTableOutput,
    ValidateTableUseCase,
)

__all__ = [
    "ValidateTableInput",
    "ValidateTableOutput",
    "ValidateTableUseCase",
]
