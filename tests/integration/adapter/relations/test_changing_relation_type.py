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
