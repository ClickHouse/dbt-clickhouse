import pytest
from dbt.adapters.clickhouse.column import ClickHouseColumn


@pytest.mark.parametrize(
    'dtype',
    [
        'Decimal(18, 4)',
        'Decimal(18,4)',
        'Decimal(10)',
        'Decimal',
        'Decimal()',
        'DECIMAL(18,4)',
        'Decimal32(2)',
        'Decimal64(4)',
        'Decimal128(2)',
        'Decimal256(6)',
    ],
)
def test_decimal_data_type_keeps_spelling(dtype):
    col = ClickHouseColumn('x', dtype)
    assert col.is_numeric()
    assert col.data_type == dtype


def test_nullable_decimal_data_type_keeps_spelling():
    assert ClickHouseColumn('x', 'Nullable(Decimal64(4))').data_type == 'Nullable(Decimal64(4))'


def test_numeric_type_builds_decimal_from_precision_and_scale():
    # dbt's type_numeric macro calls numeric_type('numeric', 28, 6)
    assert ClickHouseColumn.numeric_type('numeric', 28, 6) == 'Decimal(28, 6)'
