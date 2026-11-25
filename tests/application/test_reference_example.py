"""Golden behavior-driven tests for _reference_example."""

import pytest

from oracle2parquet.adapters.outbound.in_memory_schema_catalog import InMemorySchemaCatalog
from oracle2parquet.application._reference_example import (
    ValidateTableInput,
    ValidateTableOutput,
    ValidateTableUseCase,
)
from oracle2parquet.domain.errors import (
    DomainError,
    InvalidTableNameError,
    UnsupportedOracleTypeError,
)
from oracle2parquet.domain.reference_example import ColumnSpec


def test_maps_supported_oracle_columns_to_parquet_schema() -> None:
    catalog = InMemorySchemaCatalog(
        {
            "ORDERS": (
                ColumnSpec(name="id", data_type="NUMBER", precision=18, scale=0),
                ColumnSpec(name="big_id", data_type="NUMBER", precision=20, scale=0),
                ColumnSpec(name="amount", data_type="NUMBER", precision=12, scale=2),
                ColumnSpec(name="created_at", data_type="DATE"),
                ColumnSpec(name="status", data_type="VARCHAR2"),
            )
        }
    )
    use_case = ValidateTableUseCase(schema_catalog=catalog)

    result = use_case.execute(ValidateTableInput(table_name=" orders "))

    assert result == ValidateTableOutput(
        table_name="ORDERS",
        parquet_schema={
            "ID": "int64",
            "BIG_ID": "decimal128(20, 0)",
            "AMOUNT": "decimal128(12, 2)",
            "CREATED_AT": "timestamp[us]",
            "STATUS": "string",
        },
    )


@pytest.mark.parametrize(
    ("column", "expected_message"),
    [
        (ColumnSpec(name="payload", data_type="CLOB"), "unsupported Oracle type 'CLOB'"),
        (
            ColumnSpec(name="raw_num", data_type="NUMBER", precision=None),
            "unbounded NUMBER without precision",
        ),
        (
            ColumnSpec(name="tz_ts", data_type="TIMESTAMP WITH TIME ZONE"),
            "unsupported Oracle type 'TIMESTAMP WITH TIME ZONE'",
        ),
    ],
)
def test_rejects_unsupported_oracle_types_with_explicit_error(
    column: ColumnSpec, expected_message: str
) -> None:
    catalog = InMemorySchemaCatalog({"BAD_TABLE": (column,)})
    use_case = ValidateTableUseCase(schema_catalog=catalog)

    with pytest.raises(UnsupportedOracleTypeError, match=expected_message):
        use_case.execute(ValidateTableInput(table_name="BAD_TABLE"))


def test_rejects_empty_table_name() -> None:
    catalog = InMemorySchemaCatalog({})
    use_case = ValidateTableUseCase(schema_catalog=catalog)

    with pytest.raises(InvalidTableNameError, match="table name must not be empty"):
        use_case.execute(ValidateTableInput(table_name="   "))


def test_rejects_missing_table() -> None:
    catalog = InMemorySchemaCatalog({})
    use_case = ValidateTableUseCase(schema_catalog=catalog)

    with pytest.raises(DomainError, match="has no columns or does not exist"):
        use_case.execute(ValidateTableInput(table_name="MISSING"))
