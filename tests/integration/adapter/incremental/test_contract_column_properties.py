"""Column-level `default`, `codec` and `ttl` apply only to models with an enforced contract.

TTL is applied to the storage table only, never to the Distributed table.
`event_date` lies in the future so that no TTL expires during a test.
"""

import os
import re

import pytest
from dbt.tests.util import run_dbt, write_file

from tests.integration.adapter.v2_compatibility import skip_on_v2

skip_properties_on_v2 = skip_on_v2(
    'unskip once #741 (column codec and ttl changes) and #877 (column default) are ported to v2'
)

COLUMN_DDL = re.compile(
    r"^\s+`([^`]+)` (\S+)(?: DEFAULT (.+?))?(?: CODEC\((.+?)\))?(?: TTL (.+))?$"
)


def column_definitions(project, table):
    """Map each column of `table` to (type, default, codec, ttl), read from its DDL."""
    ddl = project.run_sql(f"SHOW CREATE TABLE {project.test_schema}.{table}", fetch="one")[0]
    columns = {}
    for line in ddl.splitlines():
        match = COLUMN_DDL.match(line.rstrip(","))
        if match:
            name, data_type, default, codec, ttl = match.groups()
            columns[name] = (data_type, default, codec, ttl)
    return columns


def assert_columns(project, model, expected):
    """Check the storage table, and for distributed models the Distributed table too."""
    if "distributed" not in model:
        assert column_definitions(project, model) == expected
        return
    assert column_definitions(project, f"{model}_local") == expected
    without_ttl = {
        name: (t, default, codec, None) for name, (t, default, codec, _) in expected.items()
    }
    assert column_definitions(project, model) == without_ttl


def skip_without_cluster(model):
    if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
        pytest.skip("Not on a cluster")


def write_schema(project, template, columns):
    write_file(template % {"columns": columns}, project.project_root, "models", "schema.yml")


TTL_30 = "event_date + toIntervalDay(30)"
TTL_60 = "event_date + toIntervalDay(60)"

append_sql = """
{{
    config(
        materialized='%s',
        unique_key='id',
        on_schema_change='append_new_columns'
    )
}}

{%% if not is_incremental() %%}
select number as id, 'first' as status from numbers(3)
{%% else %%}
-- `added` has a TTL on `event_date`, which is added in the same run and comes later
select
    number as id,
    'new' as status,
    number + 10 as added,
    number + 20 as added_with_default,
    toDate('2100-01-01') as event_date
from numbers(2, 3)
{%% endif %%}
"""

append_first_columns = """
      - name: id
        data_type: UInt64
      - name: status
        data_type: String
        default: "'auto'"
"""

append_second_columns = f"""
      - name: id
        data_type: UInt64
      - name: status
        data_type: String
        default: "'auto'"
      - name: added
        data_type: UInt64
        codec: ZSTD
        ttl: {TTL_30}
      - name: added_with_default
        data_type: UInt64
        default: 42
        codec: ZSTD
      - name: event_date
        data_type: Date
"""

append_yml = """
version: 2
models:
  - name: append
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: append_distributed
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: append_no_contract
    columns:%(columns)s
  - name: append_distributed_no_contract
    columns:%(columns)s
"""


@skip_properties_on_v2
class TestAppendColumnsWithProperties:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "append.sql": append_sql % "incremental",
            "append_distributed.sql": append_sql % "distributed_incremental",
            "append_no_contract.sql": append_sql % "incremental",
            "append_distributed_no_contract.sql": append_sql % "distributed_incremental",
            "schema.yml": append_yml % {"columns": append_first_columns},
        }

    @pytest.mark.parametrize(
        "model",
        ("append", "append_distributed", "append_no_contract", "append_distributed_no_contract"),
    )
    def test_append(self, project, model):
        skip_without_cluster(model)

        write_schema(project, append_yml, append_first_columns)
        run_dbt(["run", "--select", model])
        write_schema(project, append_yml, append_second_columns)
        run_dbt(["run", "--select", model])

        contract = "no_contract" not in model
        # Rows from the first run have no value for the added columns, so they read the default
        old_row_value = 42 if contract else 0
        rows = project.run_sql(
            f"select id, status, added, added_with_default from {model} order by id", fetch="all"
        )
        assert rows == [
            (0, "first", 0, old_row_value),
            (1, "first", 0, old_row_value),
            (2, "new", 12, 22),
            (3, "new", 13, 23),
            (4, "new", 14, 24),
        ]

        assert_columns(
            project,
            model,
            {
                "id": ("UInt64", None, None, None),
                "status": ("String", "'auto'" if contract else None, None, None),
                "added": (
                    ("UInt64", None, "ZSTD(1)", TTL_30)
                    if contract
                    else ("UInt64", None, None, None)
                ),
                "added_with_default": (
                    ("UInt64", "42", "ZSTD(1)", None) if contract else ("UInt64", None, None, None)
                ),
                "event_date": ("Date", None, None, None),
            },
        )


sync_sql = """
{{
    config(
        materialized='%s',
        unique_key='id',
        on_schema_change='sync_all_columns'
    )
}}

{%% if not is_incremental() %%}
select
    toUInt8(number) as id,
    toUInt32(number) as retyped,
    toUInt32(number) as retyped_with_properties,
    number as dropped_a,
    number as dropped_b,
    toDate('2100-01-01') as event_date
from numbers(3)
{%% else %%}
select
    toUInt8(number) as id,
    toUInt64(number) as retyped,
    toUInt64(number) as retyped_with_properties,
    number + 10 as added,
    toDate('2100-01-01') as event_date
from numbers(2, 3)
{%% endif %%}
"""

sync_first_columns = """
      - name: id
        data_type: UInt8
      - name: retyped
        data_type: UInt32
      - name: retyped_with_properties
        data_type: UInt32
      - name: dropped_a
        data_type: UInt64
      - name: dropped_b
        data_type: UInt64
      - name: event_date
        data_type: Date
"""

sync_second_columns = f"""
      - name: id
        data_type: UInt8
      - name: retyped
        data_type: UInt64
      - name: retyped_with_properties
        data_type: UInt64
        default: 7
        codec: ZSTD
        ttl: {TTL_30}
      - name: added
        data_type: UInt64
        default: 42
        codec: LZ4
        ttl: {TTL_60}
      - name: event_date
        data_type: Date
"""

sync_yml = """
version: 2
models:
  - name: sync_distributed
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: sync_no_contract
    columns:%(columns)s
"""


@skip_properties_on_v2
class TestSyncAllColumnsWithProperties:
    """One run drops two columns, retypes two (one gaining all properties) and adds one."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sync_distributed.sql": sync_sql % "distributed_incremental",
            "sync_no_contract.sql": sync_sql % "incremental",
            "schema.yml": sync_yml % {"columns": sync_first_columns},
        }

    # dbt-core only allows sync_all_columns on contracted models that are not `incremental`
    @pytest.mark.parametrize("model", ("sync_distributed", "sync_no_contract"))
    def test_sync_all_columns(self, project, model):
        skip_without_cluster(model)

        write_schema(project, sync_yml, sync_first_columns)
        run_dbt(["run", "--select", model])
        write_schema(project, sync_yml, sync_second_columns)
        run_dbt(["run", "--select", model])

        contract = "no_contract" not in model
        old_row_value = 42 if contract else 0
        rows = project.run_sql(f"select id, added from {model} order by id", fetch="all")
        assert rows == [(0, old_row_value), (1, old_row_value), (2, 12), (3, 13), (4, 14)]

        assert_columns(
            project,
            model,
            {
                "id": ("UInt8", None, None, None),
                "retyped": ("UInt64", None, None, None),
                "retyped_with_properties": (
                    ("UInt64", "7", "ZSTD(1)", TTL_30) if contract else ("UInt64", None, None, None)
                ),
                "event_date": ("Date", None, None, None),
                "added": (
                    ("UInt64", "42", "LZ4", TTL_60) if contract else ("UInt64", None, None, None)
                ),
            },
        )


rebuild_sql = """
{{ config(materialized='%s') }}
select
    number as id,
    'x' as status,
    number as score,
    number + 1 as value,
    toDate('2100-01-01') as event_date,
    toDateTime('2100-01-01 00:00:00') as loaded_at
from numbers(3)
"""

# Covers each property alone and combined, and string, number, date and function defaults
rebuild_columns = f"""
      - name: id
        data_type: UInt64
      - name: status
        data_type: String
        default: "'unknown'"
      - name: score
        data_type: UInt64
        default: 0
        codec: ZSTD
      - name: value
        data_type: UInt64
        codec: LZ4
        ttl: {TTL_60}
      - name: event_date
        data_type: Date
        default: "'2024-01-01'"
      - name: loaded_at
        data_type: DateTime
        default: now()
        codec: LZ4
        ttl: loaded_at + toIntervalDay(30)
"""

rebuild_yml = """
version: 2
models:
  - name: rebuild_table
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: rebuild_table_no_contract
    columns:%(columns)s
  - name: rebuild_distributed
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: rebuild_distributed_no_contract
    columns:%(columns)s
"""


@skip_properties_on_v2
class TestRebuildWithColumnProperties:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "rebuild_table.sql": rebuild_sql % "table",
            "rebuild_table_no_contract.sql": rebuild_sql % "table",
            "rebuild_distributed.sql": rebuild_sql % "distributed_table",
            "rebuild_distributed_no_contract.sql": rebuild_sql % "distributed_table",
            "schema.yml": rebuild_yml % {"columns": rebuild_columns},
        }

    @pytest.mark.parametrize(
        "model",
        (
            "rebuild_table",
            "rebuild_table_no_contract",
            "rebuild_distributed",
            "rebuild_distributed_no_contract",
        ),
    )
    def test_rebuild(self, project, model):
        skip_without_cluster(model)

        # The second run rebuilds the existing table
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])

        expected = {
            "id": ("UInt64", None, None, None),
            "status": ("String", "'unknown'", None, None),
            "score": ("UInt64", "0", "ZSTD(1)", None),
            "value": ("UInt64", None, "LZ4", TTL_60),
            "event_date": ("Date", "'2024-01-01'", None, None),
            "loaded_at": ("DateTime", "now()", "LZ4", "loaded_at + toIntervalDay(30)"),
        }
        if "no_contract" in model:
            expected = {name: (column[0], None, None, None) for name, column in expected.items()}
        storage_table = f"{model}_local" if "distributed" in model else model
        assert column_definitions(project, storage_table) == expected
