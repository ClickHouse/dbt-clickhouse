import os

import pytest
from dbt.artifacts.schemas import results
from dbt.tests.adapter.store_test_failures_tests import _files, basic


class TestStoreTestFailuresAsInteractions(basic.StoreTestFailuresAsInteractions):
    pass


class TestStoreTestFailuresAsProjectLevelOff(basic.StoreTestFailuresAsProjectLevelOff):
    pass


class TestStoreTestFailuresAsProjectLevelView(basic.StoreTestFailuresAsProjectLevelView):
    pass


class TestStoreTestFailuresAsProjectLevelEphemeral(basic.StoreTestFailuresAsProjectLevelEphemeral):
    pass


class TestStoreTestFailuresAsGeneric(basic.StoreTestFailuresAsGeneric):
    # The seed has an empty `shirt`. ClickHouse loads it into a plain String column as '',
    # so the not_null test on `shirt` would pass instead of failing.
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"+column_types": {"shirt": "Nullable(String)"}}}


class TestStoreTestFailuresAsExceptions(basic.StoreTestFailuresAsExceptions):
    pass


TEST__TABLE_DISABLE_ON_CLUSTER = """
{{ config(store_failures_as="table", store_failures=True, disable_on_cluster='true') }}
select *
from {{ ref('chipmunks') }}
where shirt = 'green'
"""


@pytest.mark.skipif(
    os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '', reason='Not on a cluster'
)
class StoreTestFailuresOnClusterBase(basic.StoreTestFailuresAsBase):
    def count_on_cluster(self, project, name):
        cluster = project.test_config['cluster']
        return project.run_sql(
            f"select count() from clusterAllReplicas('{cluster}', system.tables) "
            f"where database = '{self.audit_schema}' and name = '{name}'",
            fetch="one",
        )[0]

    def host_count(self, project):
        cluster = project.test_config['cluster']
        return project.run_sql(
            f"select count() from system.clusters where cluster = '{cluster}'", fetch="one"
        )[0]


class TestStoreTestFailuresOnCluster(StoreTestFailuresOnClusterBase):
    """The relations that hold stored test failures follow the cluster settings, like models."""

    @pytest.fixture(scope="class")
    def tests(self):
        return {
            "view_true.sql": _files.TEST__VIEW_TRUE,
            "table_true.sql": _files.TEST__TABLE_TRUE,
        }

    def test_stored_failures_are_created_on_cluster(self, project):
        host_count = self.host_count(project)
        expected_results = {
            basic.TestResult("view_true", results.TestStatus.Fail, "view"),
            basic.TestResult("table_true", results.TestStatus.Fail, "table"),
        }

        # The second run drops the stored relations from the first one and creates them again.
        for _ in range(2):
            self.run_and_assert(project, expected_results)
            assert self.count_on_cluster(project, "view_true") == host_count
            assert self.count_on_cluster(project, "table_true") == host_count


class TestStoreTestFailuresDisableOnCluster(StoreTestFailuresOnClusterBase):
    """A test's disable_on_cluster config keeps its stored failures on one node."""

    @pytest.fixture(scope="class")
    def tests(self):
        return {"table_disable_on_cluster.sql": TEST__TABLE_DISABLE_ON_CLUSTER}

    def test_stored_failures_stay_on_one_node(self, project):
        expected_results = {
            basic.TestResult("table_disable_on_cluster", results.TestStatus.Fail, "table"),
        }

        for _ in range(2):
            self.run_and_assert(project, expected_results)
            assert self.count_on_cluster(project, "table_disable_on_cluster") == 1
