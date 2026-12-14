import os

import pytest
from dbt.tests.util import run_dbt

source_sql = """
{{ config(materialized='table', order_by='(day, id)') }}
select number as id, toDate('2025-01-01') + number % 30 as day from numbers(10)
"""

# Building the set for IN runs the subquery, which throws
SUBQUERY = "select day from {table} where throwIf(id >= 0, 'set was built') = 0"
# Reads like a Distributed table, which runs GLOBAL subqueries on the initiator
DISTRIBUTED = "remote('127.0.0.{{1,2}}', {table})"


class TestColumnsInQuerySkipsInSubquery:
    @pytest.fixture(scope="class")
    def models(self):
        return {"source_table.sql": source_sql}

    @pytest.mark.parametrize(
        "model_sql",
        [
            "select id from {table} where day in ({subquery})",
            "with s as ({subquery}) select id from {table} where day in s",
            "select id from {table} where day global in ({subquery})",
            "select a.id from {table} a global join ({subquery}) b on a.day = b.day",
        ],
        ids=["in_subquery", "in_cte", "global_in", "global_join"],
    )
    @pytest.mark.parametrize(
        "distributed",
        [
            False,
            pytest.param(
                True,
                marks=pytest.mark.skipif(
                    os.environ.get('DBT_CH_TEST_CLOUD', '').lower() in ('1', 'true', 'yes'),
                    reason='ClickHouse Cloud has no Distributed tables',
                ),
            ),
        ],
        ids=["local", "distributed"],
    )
    def test_in_subquery_is_not_executed(self, project, model_sql, distributed):
        run_dbt(["run"])
        table = f"{project.test_schema}.source_table"
        if distributed:
            table = DISTRIBUTED.format(table=table)
        sql = model_sql.format(table=table, subquery=SUBQUERY.format(table=table))

        with project.adapter.connection_named("columns_in_query"):
            columns = project.adapter.get_column_schema_from_query(sql)

        assert [(column.name, column.data_type) for column in columns] == [("id", "UInt64")]
