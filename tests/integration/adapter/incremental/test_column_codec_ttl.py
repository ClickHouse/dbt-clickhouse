"""Column-level `codec` and `ttl` apply only to models with an enforced contract.

TTL is applied to the storage table only, never to the Distributed table.
`event_date` lies in the future so that no TTL expires during a test.
"""

import os
import re

import pytest
from dbt.tests.util import run_dbt, write_file

from tests.integration.adapter.v2_compatibility import skip_on_v2

skip_741_on_v2 = skip_on_v2('unskip once #741 (column codec and ttl changes) is ported to v2')

COLUMN_DDL = re.compile(r"^\s+`([^`]+)` (\S+)(?: CODEC\((.+?)\))?(?: TTL (.+))?$")


def column_definitions(project, table):
    """Map each column of `table` to (type, codec, ttl), read from its DDL."""
    ddl = project.run_sql(f"SHOW CREATE TABLE {project.test_schema}.{table}", fetch="one")[0]
    columns = {}
    for line in ddl.splitlines():
        match = COLUMN_DDL.match(line.rstrip(","))
        if match:
            name, data_type, codec, ttl = match.groups()
            columns[name] = (data_type, codec, ttl)
    return columns


def assert_columns(project, model, expected):
    """Check the storage table, and for distributed models the Distributed table too."""
    if "distributed" not in model:
        assert column_definitions(project, model) == expected
        return
    assert column_definitions(project, f"{model}_local") == expected
    without_ttl = {name: (t, codec, None) for name, (t, codec, _) in expected.items()}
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
select number as id from numbers(3)
{%% else %%}
-- `added` has a TTL on `event_date`, which is added in the same run and comes later
select
    number as id,
    number + 10 as added,
    toDate('2100-01-01') as event_date
from numbers(2, 3)
{%% endif %%}
"""

append_first_columns = """
      - name: id
        data_type: UInt64
"""

append_second_columns = f"""
      - name: id
        data_type: UInt64
      - name: added
        data_type: UInt64
        codec: ZSTD
        ttl: {TTL_30}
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


@skip_741_on_v2
class TestAppendColumnsWithCodecAndTTL:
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

        rows = project.run_sql(f"select id, added from {model} order by id", fetch="all")
        assert rows == [(0, 0), (1, 0), (2, 12), (3, 13), (4, 14)]

        contract = "no_contract" not in model
        assert_columns(
            project,
            model,
            {
                "id": ("UInt64", None, None),
                "added": ("UInt64", "ZSTD(1)", TTL_30) if contract else ("UInt64", None, None),
                "event_date": ("Date", None, None),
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
    toUInt32(number) as retyped_with_storage,
    number as dropped_a,
    number as dropped_b,
    toDate('2100-01-01') as event_date
from numbers(3)
{%% else %%}
select
    toUInt8(number) as id,
    toUInt64(number) as retyped,
    toUInt64(number) as retyped_with_storage,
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
      - name: retyped_with_storage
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
      - name: retyped_with_storage
        data_type: UInt64
        codec: ZSTD
        ttl: {TTL_30}
      - name: added
        data_type: UInt64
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


@skip_741_on_v2
class TestSyncAllColumnsWithCodecAndTTL:
    """One run drops two columns, retypes two (one gaining codec and TTL) and adds one."""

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

        rows = project.run_sql(f"select id, added from {model} order by id", fetch="all")
        assert rows == [(0, 0), (1, 0), (2, 12), (3, 13), (4, 14)]

        contract = "no_contract" not in model
        assert_columns(
            project,
            model,
            {
                "id": ("UInt8", None, None),
                "retyped": ("UInt64", None, None),
                "retyped_with_storage": (
                    ("UInt64", "ZSTD(1)", TTL_30) if contract else ("UInt64", None, None)
                ),
                "event_date": ("Date", None, None),
                "added": ("UInt64", "LZ4", TTL_60) if contract else ("UInt64", None, None),
            },
        )


distributed_table_sql = """
{{ config(materialized='distributed_table') }}
select
    number as id,
    number + 1 as value,
    toDate('2100-01-01') as event_date
from numbers(3)
"""

distributed_table_columns = f"""
      - name: id
        data_type: UInt64
      - name: value
        data_type: UInt64
        codec: LZ4
        ttl: {TTL_60}
      - name: event_date
        data_type: Date
"""

distributed_table_yml = """
version: 2
models:
  - name: rebuild_distributed
    config:
      contract:
        enforced: true
    columns:%(columns)s
  - name: rebuild_distributed_no_contract
    columns:%(columns)s
"""


class TestDistributedTableRebuildWithCodecAndTTL:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "rebuild_distributed.sql": distributed_table_sql,
            "rebuild_distributed_no_contract.sql": distributed_table_sql,
            "schema.yml": distributed_table_yml % {"columns": distributed_table_columns},
        }

    @pytest.mark.parametrize(
        "model",
        (
            pytest.param("rebuild_distributed", marks=skip_741_on_v2),
            "rebuild_distributed_no_contract",
        ),
    )
    def test_rebuild(self, project, model):
        skip_without_cluster(model)

        # The second run rebuilds the existing table
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])

        contract = "no_contract" not in model
        assert column_definitions(project, f"{model}_local") == {
            "id": ("UInt64", None, None),
            "value": ("UInt64", "LZ4", TTL_60) if contract else ("UInt64", None, None),
            "event_date": ("Date", None, None),
        }
