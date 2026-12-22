import json

import pytest
from dbt.tests.adapter.relations.test_changing_relation_type import BaseChangeRelationTypeValidator
from dbt.tests.util import run_dbt


class TestChangeRelationTypes(BaseChangeRelationTypeValidator):
    # Replacing a table with a view requires --full-refresh
    def test_changing_materialization_changes_relation_type(self, project):
        self._run_and_check_materialization("view")
        self._run_and_check_materialization("table")
        self._run_and_check_materialization("view", extra_args=["--full-refresh"])
        self._run_and_check_materialization("incremental")
        self._run_and_check_materialization("view", extra_args=["--full-refresh"])

    def test_table_to_view_without_full_refresh_fails(self, project):
        self._run_and_check_materialization("incremental")
        results = run_dbt(["run", "--vars", "materialized: view"], expect_pass=False)
        assert "currently exists as a table" in results[0].message
        relation_type = project.run_sql(
            "select engine from system.tables "
            f"where database = '{project.test_schema}' and name = 'model_mc_modelface'",
            fetch="one",
        )[0]
        assert relation_type != "View"


_TABLE_TO_VIEW_MODEL = """
{{ config(materialized=var('materialized')) }}
select {{ var('column', '1') }} as x
"""


class TestTableToViewExchange:
    @pytest.fixture(scope="class")
    def models(self):
        return {"table_to_view.sql": _TABLE_TO_VIEW_MODEL}

    def _engines(self, project):
        rows = project.run_sql(
            "select name, engine from system.tables "
            f"where database = '{project.test_schema}' and name like 'table_to_view%'",
            fetch="all",
        )
        return dict(rows)

    def test_failed_view_keeps_table(self, project):
        run_dbt(["run", "--vars", "materialized: table"])

        # The view is built before the table is touched, so a broken query keeps the table
        broken = {"materialized": "view", "column": "missing_column"}
        run_dbt(["run", "--full-refresh", "--vars", json.dumps(broken)], expect_pass=False)
        assert "MergeTree" in self._engines(project)["table_to_view"]
        assert (
            project.run_sql(
                f"select count() from {project.test_schema}.table_to_view", fetch="one"
            )[0]
            == 1
        )

        run_dbt(["run", "--full-refresh", "--vars", "materialized: view"])
        assert self._engines(project) == {"table_to_view": "View"}
