import os
from collections import Counter

import pytest
from dbt.tests.adapter.dbt_clone import fixtures
from dbt.tests.adapter.dbt_clone.test_dbt_clone import (
    BaseCloneNotPossible,
    BaseClonePossible,
    BaseCloneSameSourceAndTarget,
    BaseCloneSameTargetAndState,
)
from dbt.tests.util import run_dbt, run_dbt_and_capture
from dbt_common.exceptions import DbtRuntimeError

from tests.integration.adapter.v2_compatibility import is_dbt_v2, skip_on_v2

# dbt core v2's `clone` has no --resource-type flag; the resource_type: selector
# narrows the selection to models the same way under both engines.
MODELS_ONLY_ARGS = (
    ["--select", "resource_type:model"] if is_dbt_v2() else ["--resource-type", "model"]
)

# dbt core v2 words the missing-state error differently (dbt1007).
NO_STATE_ERROR = (
    "Use --state or --defer-state to provide a state manifest for cloning"
    if is_dbt_v2()
    else "--state or --defer-state are required for deferral, but neither was provided"
)


def table_uuids(project, schema):
    return dict(
        project.run_sql(
            f"select name, uuid from system.tables where database = '{schema}'", fetch="all"
        )
    )


def run_clone_scenario(project, other_schema, expected_relation_types):
    """The upstream BaseClonePossible / BaseCloneNotPossible scenario, with the
    models-only step expressed through MODELS_ONLY_ARGS. The no-op steps are checked in
    the database (a relation that keeps its uuid was not rebuilt) rather than through the
    result messages: Python reports "No-op" for them, dbt core v2 reports "Succeeded"
    like for any other clone result."""
    clone_args = ["clone", "--state", "state", "--target", "otherschema"]

    results = run_dbt(clone_args)
    assert len(results) == 4

    schema_relations = project.adapter.list_relations(
        database=project.database, schema=other_schema
    )
    assert Counter(r.type for r in schema_relations) == expected_relation_types
    uuids = table_uuids(project, other_schema)

    # objects already exist, so this is a no-op
    results = run_dbt(clone_args)
    assert len(results) == 4
    assert table_uuids(project, other_schema) == uuids

    # recreate all objects
    results = run_dbt([*clone_args, "--full-refresh"])
    assert len(results) == 4
    rebuilt = table_uuids(project, other_schema)
    assert set(rebuilt.values()).isdisjoint(uuids.values())

    # select only models this time
    results = run_dbt([*clone_args, *MODELS_ONLY_ARGS])
    assert len(results) == 2
    assert table_uuids(project, other_schema) == rebuilt


def assert_cloned_data(project, other_schema):
    for name in ("seed", "table_model", "my_cool_snapshot"):
        assert project.run_sql(f"select count() from {other_schema}.{name}", fetch="one")[0] == 2


class ClonePossible(BaseClonePossible):
    def test_can_clone_true(self, project, unique_schema, other_schema):
        project.create_test_schema(other_schema)
        self.run_and_save_state(project.project_root, with_snapshot=True)
        run_clone_scenario(project, other_schema, Counter({"table": 3, "view": 1}))
        assert_cloned_data(project, other_schema)

    def test_clone_no_state(self, project, unique_schema, other_schema):
        project.create_test_schema(other_schema)
        self.run_and_save_state(project.project_root, with_snapshot=True)
        with pytest.raises(DbtRuntimeError, match=NO_STATE_ERROR):
            run_dbt(["clone", "--target", "otherschema"])


class TestBaseClonePossible(ClonePossible):
    # `CLONE AS`, see TestCloneOnCluster for the `ON CLUSTER` path
    @pytest.fixture(scope="class")
    def test_config(self, test_config):
        # copy, since the session-scoped config is shared with every other test module
        return {**test_config, "cluster": ""}


@pytest.mark.skipif(
    os.environ.get('DBT_CH_TEST_CLUSTER', '').strip() == '', reason='Not on a cluster'
)
@skip_on_v2(
    'dbt core v2 still ships the clone macro from before #816 (`CLONE AS ... ON CLUSTER`), '
    'which creates empty tables on a cluster and fails on Replicated databases. '
    'Unskip once the fix is ported to v2.',
)
class TestCloneOnCluster(ClonePossible):
    pass


# the `{uuid}` macro in the database path needs ON CLUSTER
class TestCloneReplicatedDatabase(TestCloneOnCluster):
    @pytest.fixture(scope="class")
    def test_config(self, test_config):
        # copy, since the session-scoped config is shared with every other test module
        return {
            **test_config,
            "db_engine": "Replicated('/clickhouse/databases/{uuid}', '{shard}', '{replica}')",
        }


class TestCloneNotPossible(BaseCloneNotPossible):
    def test_can_clone_false(self, project, unique_schema, other_schema):
        project.create_test_schema(other_schema)
        self.run_and_save_state(project.project_root, with_snapshot=True)
        run_clone_scenario(project, other_schema, Counter({"view": 4}))
        assert_cloned_data(project, other_schema)


class TestCloneSameTargetAndState(BaseCloneSameTargetAndState):
    def test_clone_same_target_and_state(self, project, unique_schema, other_schema):
        project.create_test_schema(other_schema)
        self.run_and_save_state(project.project_root)
        clone_args = ["clone", "--defer", "--state", "target"]
        results, output = run_dbt_and_capture(clone_args, expect_pass=False)
        if is_dbt_v2():
            # dbt core v2 compares the --state path as typed with the canonical target
            # directory, so its WarnStateTargetEqual never fires for `--state target`.
            # The run still fails the way Python's does: the never-run snapshot is
            # cloned onto itself through the view fallback.
            errors = [r.unique_id for r in results if r.status == "error"]
            assert errors == ["snapshot.test.my_cool_snapshot"]
        else:
            assert "The state and target directories are the same: 'target'" in output


class TestCloneSameSourceAndTarget(BaseCloneSameSourceAndTarget):
    # The upstream base class declares `models`/`snapshots` as plain methods (the
    # `@pytest.fixture` decorator is missing), and its test uses Postgres-style
    # three-part names and an engine-less `CREATE TABLE ... AS SELECT`. Re-declare
    # the fixtures properly and override the test with ClickHouse-valid SQL.
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "source_based_model.sql": fixtures.source_based_model_sql,
            "source_schema.yml": fixtures.source_schema_yml,
        }

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {}

    def test_clone_same_source_and_target(self, project, unique_schema):
        """Cloning a relation onto itself should be skipped, not executed."""
        project.run_sql(f"DROP TABLE IF EXISTS {unique_schema}.source_table")
        project.run_sql(
            f"""
            CREATE TABLE {unique_schema}.source_table
            ENGINE = MergeTree
            ORDER BY id
            AS
            SELECT 1 AS id, 'test_data' AS name
            UNION ALL
            SELECT 2 AS id, 'more_data' AS name
            """
        )

        run_dbt(["run"])

        # Save state, then clone with the default target (same schema as state)
        self.copy_state(project.project_root)
        clone_args = ["clone", "--state", "state", "--full-refresh", "--log-level", "debug"]

        _, output = run_dbt_and_capture(clone_args)

        assert "skipping clone for relation" in output
        # a view fallback would have replaced the table with a view of itself
        (engine,) = project.run_sql(
            f"select engine from system.tables where database = '{unique_schema}' and name = 'source_based_model'",
            fetch="one",
        )
        # Cloud stores MergeTree as SharedMergeTree
        assert engine.endswith("MergeTree")
        assert project.run_sql(
            f"select count() from {unique_schema}.source_based_model", fetch="one"
        ) == (2,)
