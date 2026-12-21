from unittest.mock import MagicMock, patch

import pytest
from dbt.adapters.clickhouse.column import ClickHouseColumn
from dbt.adapters.clickhouse.impl import ClickHouseAdapter
from dbt_common.exceptions import DbtRuntimeError


@pytest.mark.parametrize(
    'data_type',
    [
        'String',
        'Nullable(String)',
        'Nullable(UInt64)',
        'LowCardinality(String)',
        'LowCardinality(Nullable(String))',
        'LowCardinality(Nullable(FixedString(16)))',
        'Array(Nullable(String))',
    ],
)
def test_column_str_preserves_data_type(data_type):
    column = ClickHouseColumn('name', data_type)

    assert str(column) == f'name {data_type}'


def test_schema_change_error_preserves_nullable_type():
    adapter = ClickHouseAdapter.__new__(ClickHouseAdapter)
    existing_columns = [ClickHouseColumn('id', 'UInt64')]
    new_columns = [*existing_columns, ClickHouseColumn('name', 'Nullable(String)')]

    with (
        patch.object(adapter, 'get_columns_in_relation', return_value=existing_columns),
        patch.object(adapter, 'get_column_schema_from_query', return_value=new_columns),
        pytest.raises(DbtRuntimeError) as error,
    ):
        adapter.check_incremental_schema_changes('fail', MagicMock(), 'select ...')

    assert 'name Nullable(String)' in str(error.value)
