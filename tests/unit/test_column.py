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


@pytest.mark.parametrize(
    'existing_type, new_type, is_changed',
    [
        ('Int32', 'Nullable(Int32)', True),
        ('Nullable(Int32)', 'Int32', True),
        ('String', 'LowCardinality(String)', True),
        ('LowCardinality(String)', 'String', True),
        ('LowCardinality(String)', 'LowCardinality(Nullable(String))', True),
        ('LowCardinality(Nullable(String))', 'Nullable(String)', True),
        ('Nullable(Int32)', 'Nullable(Int64)', True),
        ('Decimal(10, 2)', 'Decimal(12, 2)', True),
        ('FixedString(16)', 'FixedString(32)', True),
        ('Nullable(Int32)', 'Nullable(Int32)', False),
        ('LowCardinality(Nullable(String))', 'LowCardinality(Nullable(String))', False),
        ('Nullable(Decimal(10, 2))', 'Nullable(Decimal(10, 2))', False),
        ('FixedString(16)', 'FixedString(16)', False),
    ],
)
def test_schema_change_compares_full_type(existing_type, new_type, is_changed):
    adapter = ClickHouseAdapter.__new__(ClickHouseAdapter)
    new_column = ClickHouseColumn('col', new_type)

    with (
        patch.object(
            adapter,
            'get_columns_in_relation',
            return_value=[ClickHouseColumn('col', existing_type)],
        ),
        patch.object(adapter, 'get_column_schema_from_query', return_value=[new_column]),
    ):
        changes = adapter.check_incremental_schema_changes(
            'sync_all_columns', MagicMock(), 'select ...'
        )

    assert changes.columns_to_modify == ([new_column] if is_changed else [])
