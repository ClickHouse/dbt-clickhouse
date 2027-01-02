import json
import os

import pytest
from dbt.adapters.clickhouse.util import engine_can_atomic_exchange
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
{{ config(materialized=var('materialized'), disable_on_cluster=var('disable_on_cluster', false)) }}
select {{ var('column', '1') }} as x
"""


_ON_CLUSTER_ONLY = pytest.mark.skipif(
    os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '', reason='Not on a cluster'
)


class TableToViewBase:
    @pytest.fixture(scope="class")
    def models(self):
        return {"table_to_view.sql": _TABLE_TO_VIEW_MODEL}

    @pytest.fixture
    def require_exchange(self, project):
        db_engine = project.run_sql(
            f"select engine from system.databases where name = '{project.test_schema}'",
            fetch="one",
        )[0]
        if not engine_can_atomic_exchange(db_engine):
            pytest.skip(f"{db_engine} databases cannot exchange tables")

    def _engines(self, project):
        rows = project.run_sql(
            "select name, engine from system.tables "
            f"where database = '{project.test_schema}' and name like 'table_to_view%'",
            fetch="all",
        )
        return dict(rows)

    def _cluster_engines(self, project):
        rows = project.run_sql(
            "select name, engine, count() "
            f"from clusterAllReplicas('{project.test_config['cluster']}', system.tables) "
            f"where database = '{project.test_schema}' and name like 'table_to_view%' "
            "group by name, engine",
            fetch="all",
        )
        return {(name, engine): count for name, engine, count in rows}

    def _create_on_cluster(self, project, name):
        project.run_sql(
            f"create table {project.test_schema}.{name} "
            f"on cluster '{project.test_config['cluster']}' (x UInt8) engine MergeTree order by x"
        )

    def _run_local_only(self, materialized):
        run_vars = {"materialized": materialized, "disable_on_cluster": True}
        run_dbt(["run", "--full-refresh", "--vars", json.dumps(run_vars)])


@pytest.mark.usefixtures("require_exchange")
class TestTableToViewExchange(TableToViewBase):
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


@_ON_CLUSTER_ONLY
@pytest.mark.usefixtures("require_exchange")
class TestTableToViewExchangeDisableOnCluster(TableToViewBase):
    def test_exchange_stays_local(self, project):
        self._run_local_only("table")
        # A stale backup on every node: only the local one may be dropped
        self._create_on_cluster(project, "table_to_view__dbt_backup")
        self._run_local_only("view")
        assert self._engines(project) == {"table_to_view": "View"}
        assert self._cluster_engines(project) == {
            ("table_to_view", "View"): 1,
            ("table_to_view__dbt_backup", "MergeTree"): 2,
        }


@_ON_CLUSTER_ONLY
class TestTableToViewDropDisableOnCluster(TableToViewBase):
    @pytest.fixture(scope="class")
    def test_config(self, test_config):
        # copy, since the session-scoped config is shared with every other test module;
        # Memory databases cannot exchange tables, so the table is dropped first
        return {**test_config, "db_engine": "Memory"}

    def test_drop_stays_local(self, project):
        self._create_on_cluster(project, "table_to_view")
        self._run_local_only("view")
        assert self._cluster_engines(project) == {
            ("table_to_view", "View"): 1,
            ("table_to_view", "MergeTree"): 2,
        }
