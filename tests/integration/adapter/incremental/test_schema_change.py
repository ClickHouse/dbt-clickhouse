import os

import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

from tests.integration.adapter.v2_compatibility import skip_on_v2

skip_802_on_v2 = skip_on_v2(
    'v2 lacks the 1.10.4 incremental strategy changes (#802), tracked in #830'
)

schema_change_sql = """
{{
    config(
        materialized='%s',
        unique_key='col_1',
        on_schema_change='%s'
    )
}}

{%% if not is_incremental() %%}
select
    number as col_1,
    number + 1 as col_2
from numbers(3)
{%% else %%}
select
    number as col_1,
    number + 1 as col_2,
    number + 2 as col_3
from numbers(2, 3)
{%% endif %%}
"""


class TestOnSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema_change_ignore.sql": schema_change_sql % ("incremental", "ignore"),
            "schema_change_fail.sql": schema_change_sql % ("incremental", "fail"),
            "schema_change_append.sql": schema_change_sql % ("incremental", "append_new_columns"),
            "schema_change_distributed_ignore.sql": schema_change_sql
            % ("distributed_incremental", "ignore"),
            "schema_change_distributed_fail.sql": schema_change_sql
            % ("distributed_incremental", "fail"),
            "schema_change_distributed_append.sql": schema_change_sql
            % ("distributed_incremental", "append_new_columns"),
        }

    @pytest.mark.parametrize("model", ("schema_change_ignore", "schema_change_distributed_ignore"))
    def test_ignore(self, project, model):
        if (
            model == "schema_change_distributed_ignore"
            and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == ''
        ):
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert len(result) == 3
        assert result[0][1] == 1
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model}", fetch="all")
        assert len(result) == 5

    @pytest.mark.parametrize("model", ("schema_change_fail", "schema_change_distributed_fail"))
    def test_fail(self, project, model):
        if (
            model == "schema_change_distributed_fail"
            and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == ''
        ):
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert len(result) == 3
        assert result[0][1] == 1
        _, log_output = run_dbt_and_capture(
            [
                "run",
                "--select",
                model,
            ],
            expect_pass=False,
        )
        assert 'out of sync' in log_output.lower()

    @pytest.mark.parametrize("model", ("schema_change_append", "schema_change_distributed_append"))
    def test_append(self, project, model):
        if (
            model == "schema_change_distributed_append"
            and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == ''
        ):
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert len(result) == 3
        assert result[0][1] == 1
        run_dbt(["--debug", "run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert result[0][2] == 0
        assert result[3][2] == 5


# contains dropped, added, and changed (type) columns
complex_schema_change_sql = """
{{
    config(
        materialized='%s',
        unique_key='col_1',
        on_schema_change='%s'
    )
}}

{%% if not is_incremental() %%}
select
    toUInt8(number) as col_1,
    number + 1 as col_2
from numbers(3)
{%% else %%}
select
    toFloat32(number) as col_1,
    number + 2 as col_3
from numbers(2, 3)
{%% endif %%}
"""


class TestComplexSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "complex_schema_change_fail.sql": complex_schema_change_sql % ("incremental", "fail"),
            "complex_schema_change_append.sql": complex_schema_change_sql
            % ("incremental", "append_new_columns"),
            "complex_schema_change_sync.sql": complex_schema_change_sql
            % ("incremental", "sync_all_columns"),
            "complex_schema_change_distributed_fail.sql": complex_schema_change_sql
            % ("distributed_incremental", "fail"),
            "complex_schema_change_distributed_append.sql": complex_schema_change_sql
            % ("distributed_incremental", "append_new_columns"),
            "complex_schema_change_distributed_sync.sql": complex_schema_change_sql
            % ("distributed_incremental", "sync_all_columns"),
        }

    @pytest.mark.parametrize(
        "model",
        (
            "complex_schema_change_fail",
            "complex_schema_change_distributed_fail",
            "complex_schema_change_append",
            "complex_schema_change_distributed_append",
        ),
    )
    def test_fail(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert len(result) == 3
        assert result[0][1] == 1
        _, log_output = run_dbt_and_capture(
            [
                "run",
                "--select",
                model,
            ],
            expect_pass=False,
        )
        assert 'out of sync' in log_output.lower()

    @pytest.mark.parametrize(
        "model", ("complex_schema_change_sync", "complex_schema_change_distributed_sync")
    )
    def test_sync(self, project, model):
        if (
            model == "complex_schema_change_distributed_sync"
            and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == ''
        ):
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert len(result) == 3
        assert result[0][1] == 1
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        assert all(len(row) == 2 for row in result)
        assert result[0][1] == 0
        assert result[3][1] == 5
        result_types = project.run_sql(f"select toColumnTypeName(col_1) from {model}", fetch="one")
        assert result_types[0] == 'Float32'


type_wrapper_change_sql = """
{{
    config(
        materialized='%s',
        order_by='col_1',
        on_schema_change='%s'
    )
}}

{%% if not is_incremental() %%}
select 1 as col_1, cast('a' as %s) as col_2
{%% else %%}
select 2 as col_1, cast(%s as %s) as col_2
{%% endif %%}
"""

# Existing type, then the value and type that the next run selects
type_wrapper_changes = {
    "add_nullable": ("String", "null", "Nullable(String)"),
    "drop_nullable": ("Nullable(String)", "'b'", "String"),
    "add_low_cardinality": ("String", "'b'", "LowCardinality(String)"),
    "drop_low_cardinality": ("LowCardinality(String)", "'b'", "String"),
}


class TestTypeWrapperSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{change}_{materialization}_{mode}.sql": type_wrapper_change_sql
            % (materialization, mode, *types)
            for change, types in type_wrapper_changes.items()
            for materialization in ("incremental", "distributed_incremental")
            for mode in ("fail", "append_new_columns", "sync_all_columns")
        }

    def rows_and_type(self, project, model):
        rows = project.run_sql(f"select * from {model} order by col_1", fetch="all")
        column_type = project.run_sql(
            f"select type from system.columns "
            f"where database = currentDatabase() and table = '{model}' and name = 'col_2'",
            fetch="one",
        )
        return rows, column_type[0]

    @pytest.mark.parametrize("materialization", ("incremental", "distributed_incremental"))
    @pytest.mark.parametrize("mode", ("fail", "append_new_columns"))
    def test_fail(self, project, materialization, mode):
        if (
            "distributed" in materialization
            and not os.environ.get('DBT_CH_TEST_CLUSTER', '').strip()
        ):
            pytest.skip("Not on a cluster")
        model = f"add_nullable_{materialization}_{mode}"
        run_dbt(["run", "--select", model])
        _, log_output = run_dbt_and_capture(["run", "--select", model], expect_pass=False)
        assert 'out of sync' in log_output.lower()
        assert self.rows_and_type(project, model) == ([(1, 'a')], 'String')

    @pytest.mark.parametrize("materialization", ("incremental", "distributed_incremental"))
    @pytest.mark.parametrize(
        "change, new_value",
        (("add_nullable", None), ("add_low_cardinality", 'b'), ("drop_low_cardinality", 'b')),
    )
    def test_sync(self, project, materialization, change, new_value):
        if (
            "distributed" in materialization
            and not os.environ.get('DBT_CH_TEST_CLUSTER', '').strip()
        ):
            pytest.skip("Not on a cluster")
        model = f"{change}_{materialization}_sync_all_columns"
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])
        new_type = type_wrapper_changes[change][2]
        assert self.rows_and_type(project, model) == ([(1, 'a'), (2, new_value)], new_type)

    @pytest.mark.parametrize("materialization", ("incremental", "distributed_incremental"))
    def test_sync_cannot_drop_nullable(self, project, materialization):
        if (
            "distributed" in materialization
            and not os.environ.get('DBT_CH_TEST_CLUSTER', '').strip()
        ):
            pytest.skip("Not on a cluster")
        model = f"drop_nullable_{materialization}_sync_all_columns"
        run_dbt(["run", "--select", model])
        # ClickHouse only drops Nullable with a DEFAULT to replace NULLs, which would lose them
        run_dbt(["run", "--select", model], expect_pass=False)
        assert self.rows_and_type(project, model) == ([(1, 'a')], 'Nullable(String)')


out_of_order_columns_sql = """
{{
    config(
        materialized='%s',
        %s,
        on_schema_change='fail'
    )
}}

{%% if not is_incremental() %%}
select 1 as col_1, 2 as col_2
{%% else %%}
select 4 as col_2, 3 as col_1
{%% endif %%}
"""


class TestReordering:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "out_of_order_columns_delete_insert.sql": out_of_order_columns_sql
            % ("incremental", "incremental_strategy='delete+insert', unique_key='col_1'"),
            "out_of_order_columns_delete_insert_distributed.sql": out_of_order_columns_sql
            % (
                "distributed_incremental",
                "incremental_strategy='delete+insert', unique_key='col_1'",
            ),
            "out_of_order_columns_legacy.sql": out_of_order_columns_sql
            % ("incremental", "incremental_strategy='legacy', unique_key='col_1'"),
            "out_of_order_columns_legacy_distributed.sql": out_of_order_columns_sql
            % ("distributed_incremental", "incremental_strategy='legacy', unique_key='col_1'"),
            "out_of_order_columns_append.sql": out_of_order_columns_sql
            % ("incremental", "incremental_strategy='append'"),
            "out_of_order_columns_append_distributed.sql": out_of_order_columns_sql
            % ("distributed_incremental", "incremental_strategy='append'"),
            "out_of_order_columns_inserts_only.sql": out_of_order_columns_sql
            % ("incremental", "inserts_only=True"),
            "out_of_order_columns_inserts_only_distributed.sql": out_of_order_columns_sql
            % ("distributed_incremental", "inserts_only=True"),
        }

    @pytest.mark.parametrize(
        "model",
        (
            "out_of_order_columns_delete_insert",
            "out_of_order_columns_delete_insert_distributed",
            "out_of_order_columns_legacy",
            "out_of_order_columns_legacy_distributed",
            pytest.param("out_of_order_columns_append", marks=skip_802_on_v2),
            pytest.param("out_of_order_columns_append_distributed", marks=skip_802_on_v2),
            pytest.param("out_of_order_columns_inserts_only", marks=skip_802_on_v2),
            pytest.param("out_of_order_columns_inserts_only_distributed", marks=skip_802_on_v2),
        ),
    )
    def test_reordering(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select col_1, col_2 from {model} order by col_1", fetch="all")
        assert result == [(1, 2), (3, 4)]


new_column_not_last_sql = """
{{
    config(
        materialized='%s',
        incremental_strategy='append',
        on_schema_change='append_new_columns'
    )
}}

{%% if not is_incremental() %%}
select 1 as col_1, 1 as col_2
{%% else %%}
select 2 as col_1, 3 as col_3, 2 as col_2
{%% endif %%}
"""


@skip_802_on_v2
class TestAppendNewColumnNotLast:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "new_column_not_last.sql": new_column_not_last_sql % "incremental",
            "new_column_not_last_distributed.sql": new_column_not_last_sql
            % "distributed_incremental",
        }

    @pytest.mark.parametrize("model", ("new_column_not_last", "new_column_not_last_distributed"))
    def test_append(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])
        # The table appends col_3 last, while the model selects it second
        result = project.run_sql(
            f"select col_1, col_2, col_3 from {model} order by col_1", fetch="all"
        )
        assert result == [(1, 1, 0), (2, 2, 3)]


fixed_string_append_sql = """
{{
    config(
        materialized='%s',
        unique_key='col_1',
        on_schema_change='append_new_columns'
    )
}}

{%% if not is_incremental() %%}
select
    number as col_1,
    toFixedString(toString(number + 1), 16) as col_2
from numbers(3)
{%% else %%}
select
    number as col_1,
    toFixedString(toString(number + 1), 16) as col_2,
    toFixedString(toString(number + 2), 16) as col_3
from numbers(2, 3)
{%% endif %%}
"""

fixed_string_sync_sql = """
{{
    config(
        materialized='%s',
        unique_key='col_1',
        on_schema_change='sync_all_columns'
    )
}}

{%% if not is_incremental() %%}
select
    number as col_1,
    toFixedString(toString(number + 1), 16) as col_2
from numbers(3)
{%% else %%}
select
    number as col_1,
    toFixedString(toString(number + 1), 32) as col_2
from numbers(2, 3)
{%% endif %%}
"""


class TestFixedStringSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "fixed_string_append.sql": fixed_string_append_sql % "incremental",
            "fixed_string_append_distributed.sql": fixed_string_append_sql
            % "distributed_incremental",
            "fixed_string_sync.sql": fixed_string_sync_sql % "incremental",
            "fixed_string_sync_distributed.sql": fixed_string_sync_sql % "distributed_incremental",
        }

    def column_type(self, project, model, column):
        result = project.run_sql(
            f"select type from system.columns "
            f"where database = currentDatabase() and table = '{model}' and name = '{column}'",
            fetch="one",
        )
        return result[0]

    @pytest.mark.parametrize("model", ("fixed_string_append", "fixed_string_append_distributed"))
    def test_append(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])
        # The ALTER that adds col_3 must use the exact type; the collapsed String
        # rendering silently widened the column instead
        assert self.column_type(project, model, 'col_3') == 'FixedString(16)'
        # With the collapsed rendering, this run failed the raw-dtype drift check
        run_dbt(["run", "--select", model])

    @pytest.mark.parametrize("model", ("fixed_string_sync", "fixed_string_sync_distributed"))
    def test_sync(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])
        # The MODIFY COLUMN that widens col_2 must use the exact type, not String
        assert self.column_type(project, model, 'col_2') == 'FixedString(32)'
        run_dbt(["run", "--select", model])


# No unique_key, so the default strategy is append, which checks for schema changes
named_tuple_sql = """
{{
    config(
        materialized='%s',
        on_schema_change='fail'
    )
}}

select
    number as id,
    CAST([], 'Array(Tuple(id UInt64, name String, request_count UInt64))') as tags,
    CAST((1, 'a'), 'Tuple(`from` UInt8, `table` String)') as keyword_names
from numbers(3)
"""


class TestNamedTupleSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "named_tuple.sql": named_tuple_sql % "incremental",
            "named_tuple_distributed.sql": named_tuple_sql % "distributed_incremental",
        }

    @pytest.mark.parametrize("model", ("named_tuple", "named_tuple_distributed"))
    def test_unchanged_schema(self, project, model):
        if "distributed" in model and os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '':
            pytest.skip("Not on a cluster")
        run_dbt(["run", "--select", model])
        result = project.run_sql(
            f"select type from system.columns "
            f"where database = currentDatabase() and table = '{model}' and name = 'tags'",
            fetch="one",
        )
        assert result[0] == 'Array(Tuple(id UInt64, name String, request_count UInt64))'
        # The HTTP driver reported the element names backquoted, which failed this
        # run with a spurious type change. Which of the keyword_names elements the
        # server quotes depends on its version.
        run_dbt(["run", "--select", model])
        result = project.run_sql(f"select count() from {model}", fetch="one")
        assert result[0] == 6
