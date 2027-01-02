from unittest.mock import MagicMock

from dbt.adapters.clickhouse.column import ClickHouseColumn
from dbt.adapters.clickhouse.impl import ClickHouseAdapter
from dbt_common.exceptions import DbtDatabaseError


def _adapter_with_mock_handle() -> tuple[ClickHouseAdapter, MagicMock]:
    adapter = ClickHouseAdapter.__new__(ClickHouseAdapter)
    handle = MagicMock()
    handle.columns_in_query.return_value = []
    conn = MagicMock()
    conn.handle = handle
    adapter.connections = MagicMock()
    adapter.connections.get_if_exists.return_value = conn
    return adapter, handle


def test_get_column_schema_from_query_without_settings():
    adapter, handle = _adapter_with_mock_handle()
    sql = "select 1 as id"

    adapter.get_column_schema_from_query(sql)

    handle.columns_in_query.assert_called_once_with(sql)


def test_get_column_schema_from_query_with_keyword_settings():
    adapter, handle = _adapter_with_mock_handle()
    sql = "select 1 as id"
    settings = {"join_use_nulls": 1}

    adapter.get_column_schema_from_query(sql, query_settings=settings)

    handle.columns_in_query.assert_called_once_with(sql, settings=settings)


def test_get_column_schema_from_query_with_positional_settings_dict():
    adapter, handle = _adapter_with_mock_handle()
    sql = "select 1 as id"
    settings = {"join_use_nulls": 1}

    adapter.get_column_schema_from_query(sql, settings)

    handle.columns_in_query.assert_called_once_with(sql, settings=settings)


def test_get_column_schema_from_query_ignores_non_dict_positional_arg():
    """Base adapter may pass RelationConfig as second arg; ignore non-dicts."""
    adapter, handle = _adapter_with_mock_handle()
    sql = "select 1 as id"

    adapter.get_column_schema_from_query(sql, object())

    handle.columns_in_query.assert_called_once_with(sql)


def test_normalize_data_types_uses_server_spelling():
    adapter, handle = _adapter_with_mock_handle()
    handle.columns_in_query.return_value = [
        ClickHouseColumn.create('c0', 'Tuple(id UInt64)'),
        ClickHouseColumn.create('c1', "Enum8('it\\'s' = 1)"),
    ]

    result = adapter.normalize_data_types(['Tuple(`id` UInt64)', "Enum8('it\\'s' = 1)"])

    assert result == ['Tuple(id UInt64)', "Enum8('it\\'s' = 1)"]
    handle.columns_in_query.assert_called_once_with(
        "SELECT defaultValueOfTypeName('Tuple(\\`id\\` UInt64)'), "
        "defaultValueOfTypeName('Enum8(\\'it\\\\\\'s\\' = 1)')"
    )


def test_normalize_data_types_keeps_types_the_server_rejects():
    adapter, handle = _adapter_with_mock_handle()
    handle.columns_in_query.side_effect = DbtDatabaseError('Unknown data type family: Strng')

    assert adapter.normalize_data_types(['Strng', 'UInt8']) == ['Strng', 'UInt8']


def test_normalize_data_types_keeps_types_when_one_is_missing():
    adapter, handle = _adapter_with_mock_handle()

    assert adapter.normalize_data_types(['Tuple(`id` UInt64)', None]) == [
        'Tuple(`id` UInt64)',
        None,
    ]
    assert adapter.normalize_data_types([]) == []
    handle.columns_in_query.assert_not_called()
