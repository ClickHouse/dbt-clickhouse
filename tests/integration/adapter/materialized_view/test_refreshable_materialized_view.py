"""
test refreshable materialized view creation. This is ClickHouse specific, which has a significantly different implementation
of materialized views from PostgreSQL or Oracle
"""

import json
import os

import pytest
from dbt.tests.util import check_relation_types, run_dbt

from tests.integration.adapter.materialized_view.common import (
    PEOPLE_SEED_CSV,
    SEED_SCHEMA_YML,
    refreshable_mv_model,
    target_row_count,
)

# SEED_*_TYPE: seed column types are wider on v2 until #812 is fixed
from tests.integration.adapter.v2_compatibility import SEED_INT_TYPE

# This model is parameterized, in a way, by the "run_type" dbt project variable
# This is to be able to switch between different model definitions within
# the same test run and allow us to test the evolution of a materialized view
MV_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 2 MINUTE",
               "depends_on": ['depend_on_model'],
               "depends_on_validation": True
           } if var('run_type', '') == 'validate_depends_on' else {
               "interval": "EVERY 2 MINUTE"
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""


# Refresh parameters change between runs to test in-place updates via MODIFY REFRESH
MV_REFRESH_UPDATE_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 5 MINUTE",
               "randomize": "30 SECOND"
           } if var('run_type', '') == 'update_refresh_params' else {
               "interval": "EVERY 2 MINUTE"
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

# Switches between a regular MV and a refreshable MV to test conversion handling
PLAIN_TO_REFRESHABLE_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 2 MINUTE"
           } if var('run_type', '') == 'make_refreshable' else none
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

REFRESHABLE_TO_PLAIN_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           none if var('run_type', '') == 'make_regular' else {
               "interval": "EVERY 2 MINUTE"
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

# An APPEND MV whose interval changes between runs; MODIFY REFRESH must keep APPEND
APPEND_UPDATE_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 5 MINUTE",
               "append": True
           } if var('run_type', '') == 'update_refresh_params' else {
               "interval": "EVERY 2 MINUTE",
               "append": True
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

# Adds APPEND to an existing non-APPEND refreshable MV, which cannot be done in place
ADD_APPEND_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 2 MINUTE",
               "append": True
           } if var('run_type', '') == 'add_append' else {
               "interval": "EVERY 2 MINUTE"
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

# refreshable: false must behave exactly like omitting the config
REFRESHABLE_FALSE_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=false
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""

# Toggles the APPEND setting, which cannot be changed via MODIFY REFRESH
APPEND_TOGGLE_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {
               "interval": "EVERY 2 MINUTE"
           } if var('run_type', '') == 'drop_append' else {
               "interval": "EVERY 2 MINUTE",
               "append": True
           }
       )
       )
 }}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
"""


def get_mv_ddl_and_uuid(project, mv_name):
    return project.run_sql(
        f"select create_table_query, uuid from system.tables"
        f" where database = '{project.test_schema}' and name = '{mv_name}'",
        fetch="one",
    )


class TestBasicRefreshableMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        """
        we need a base table to pull from
        """
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": MV_MODEL,
        }

    def test_create(self, project):
        """
        1. create a base table via dbt seed
        2. create a model as a refreshable materialized view, selecting from the table created in (1)
        3. check in system.view_refreshes for the table existence
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        columns = project.run_sql(f"DESCRIBE TABLE {project.test_schema}.people", fetch="all")
        assert columns[0][1] == SEED_INT_TYPE

        # create the model
        results = run_dbt()
        assert len(results) == 1

        columns = project.run_sql("DESCRIBE TABLE hackers", fetch="all")
        assert columns[0][1] == "String"

        columns = project.run_sql("DESCRIBE hackers_mv", fetch="all")
        assert columns[0][1] == "String"

        check_relation_types(
            project.adapter,
            {
                "hackers_mv": "materialized_view",
                "hackers": "table",
            },
        )

        # 2 departments, inserted exactly once by the backfill
        assert target_row_count(project, 'hackers') == 2

        if os.environ.get('DBT_CH_TEST_CLOUD', '').lower() in ('1', 'true', 'yes'):
            result = project.run_sql(
                f"""
                        SELECT
                            hostName() as replica,
                            status,
                            last_refresh_time
                        FROM clusterAllReplicas('default', 'system', 'view_refreshes')
                        WHERE database = '{project.test_schema}'
                          AND view = 'hackers_mv'
                    """,
                fetch="all",
            )
            statuses = [row[1] for row in result]
            assert 'Scheduled' in statuses or 'Running' in statuses
        else:
            result = project.run_sql(
                f"select database, view, status from system.view_refreshes where database= '{project.test_schema}' and view='hackers_mv'",
                fetch="all",
            )
            mv_status = result[0][2]
            assert mv_status in ('Scheduled', 'Running')

    def test_validate_dependency(self, project):
        """
        1. create a base table via dbt seed
        2. create a refreshable mv model with non exist dependency and validation config, selecting from the table created in (1)
        3. make sure we get an error
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        columns = project.run_sql(f"DESCRIBE TABLE {project.test_schema}.people", fetch="all")
        assert columns[0][1] == SEED_INT_TYPE

        # re-run dbt but this time with the new MV SQL
        run_vars = {"run_type": "validate_depends_on"}
        result = run_dbt(["run", "--vars", json.dumps(run_vars)], False)
        assert result[0].status == 'error'
        assert 'No existing MV found matching MV' in result[0].message


class TestModifyRefreshParamsMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": MV_REFRESH_UPDATE_MODEL,
        }

    def test_update_refresh_params(self, project):
        """
        1. create a refreshable MV
        2. re-run with changed refresh parameters (interval + randomize)
        3. verify the new schedule was applied via MODIFY REFRESH, without recreating the MV
        4. re-run with the same parameters and verify the no-op is harmless
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        ddl, uuid_before = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 2 MINUTE' in ddl

        run_vars = {"run_type": "update_refresh_params"}
        results = run_dbt(["run", "--vars", json.dumps(run_vars)])
        assert len(results) == 1

        ddl, uuid_after = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 5 MINUTE' in ddl
        assert 'RANDOMIZE FOR 30 SECOND' in ddl
        # the MV was altered in place, not dropped and recreated
        assert uuid_before == uuid_after

        # re-running with unchanged parameters reissues MODIFY REFRESH and is a no-op
        results = run_dbt(["run", "--vars", json.dumps(run_vars)])
        assert len(results) == 1
        ddl, uuid_noop = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 5 MINUTE' in ddl
        assert uuid_noop == uuid_after


class TestRegularToRefreshableMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": PLAIN_TO_REFRESHABLE_MODEL,
        }

    def test_regular_to_refreshable_requires_full_refresh(self, project):
        """
        1. create a regular (non-refreshable) MV
        2. re-run with a refreshable config and expect a clear error
        3. re-run with --full-refresh and verify the MV is now refreshable
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        run_vars = json.dumps({"run_type": "make_refreshable"})
        result = run_dbt(["run", "--vars", run_vars], False)
        assert result[0].status == 'error'
        assert 'is not refreshable' in result[0].message
        assert '--full-refresh' in result[0].message

        results = run_dbt(["run", "--full-refresh", "--vars", run_vars])
        assert len(results) == 1
        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 2 MINUTE' in ddl


class TestRefreshableToRegularMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": REFRESHABLE_TO_PLAIN_MODEL,
        }

    def test_refreshable_to_regular_requires_full_refresh(self, project):
        """
        1. create a refreshable MV
        2. re-run without the refreshable config and expect a clear error
        3. re-run with --full-refresh and verify the MV is now a regular MV
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        run_vars = json.dumps({"run_type": "make_regular"})
        result = run_dbt(["run", "--vars", run_vars], False)
        assert result[0].status == 'error'
        assert 'is refreshable' in result[0].message
        assert '--full-refresh' in result[0].message

        results = run_dbt(["run", "--full-refresh", "--vars", run_vars])
        assert len(results) == 1
        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' REFRESH ' not in ddl


class TestChangeAppendRefreshableMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": APPEND_TOGGLE_MODEL,
        }

    def test_change_append_requires_full_refresh(self, project):
        """
        1. create a refreshable MV with APPEND
        2. re-run without append and expect a clear error (APPEND can't be changed in place)
        3. re-run with --full-refresh and verify the MV no longer has APPEND
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' APPEND ' in ddl

        run_vars = json.dumps({"run_type": "drop_append"})
        result = run_dbt(["run", "--vars", run_vars], False)
        assert result[0].status == 'error'
        assert 'APPEND' in result[0].message
        assert '--full-refresh' in result[0].message

        results = run_dbt(["run", "--full-refresh", "--vars", run_vars])
        assert len(results) == 1
        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' APPEND ' not in ddl


class TestModifyRefreshParamsAppendMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": APPEND_UPDATE_MODEL,
        }

    def test_update_refresh_params_append(self, project):
        """
        1. create a refreshable MV with APPEND
        2. re-run with the same config and verify the no-op MODIFY REFRESH succeeds
        3. re-run with a changed interval and verify it was applied, keeping APPEND
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        ddl, uuid_before = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 2 MINUTE' in ddl
        assert ' APPEND ' in ddl

        # no-op re-run: MODIFY REFRESH must carry the APPEND keyword to be accepted
        results = run_dbt()
        assert len(results) == 1

        run_vars = {"run_type": "update_refresh_params"}
        results = run_dbt(["run", "--vars", json.dumps(run_vars)])
        assert len(results) == 1

        ddl, uuid_after = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert 'REFRESH EVERY 5 MINUTE' in ddl
        assert ' APPEND ' in ddl
        assert uuid_before == uuid_after


class TestAddAppendToRefreshableMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": ADD_APPEND_MODEL,
        }

    def test_add_append_requires_full_refresh(self, project):
        """
        1. create a refreshable MV without APPEND
        2. re-run with append=True and expect a clear error
        3. re-run with --full-refresh and verify the MV now has APPEND
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        run_vars = json.dumps({"run_type": "add_append"})
        result = run_dbt(["run", "--vars", run_vars], False)
        assert result[0].status == 'error'
        assert 'APPEND' in result[0].message
        assert '--full-refresh' in result[0].message

        results = run_dbt(["run", "--full-refresh", "--vars", run_vars])
        assert len(results) == 1
        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' APPEND ' in ddl


class TestRefreshableFalseMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": REFRESHABLE_FALSE_MODEL,
        }

    def test_refreshable_false_is_regular_mv(self, project):
        """
        refreshable: false must behave exactly like omitting the config:
        the MV is created as a regular MV and can be updated in place
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1

        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' REFRESH ' not in ddl

        # the update path must also treat refreshable: false as disabled
        results = run_dbt()
        assert len(results) == 1
        ddl, _ = get_mv_ddl_and_uuid(project, 'hackers_mv')
        assert ' REFRESH ' not in ddl


# Turns a plain table model into a refreshable MV with the same name, which takes the
# "target exists, view missing" path of clickhouse__update_mv
TABLE_TO_REFRESHABLE_MODEL = """
{{ config(
       materialized=('materialized_view' if var('run_type', '') == 'make_refreshable' else 'table'),
       engine='MergeTree()',
       order_by='(department)',
       refreshable=(
           {"interval": "AFTER 1 HOUR"} if var('run_type', '') == 'make_refreshable' else none
       )
       )
 }}
{% if var('run_type', '') == 'make_refreshable' %}
select
    department,
    avg(age) as average
    from {{ source('raw', 'people') }}
group by department
{% else %}
select '' as department, toFloat64(0) as average where 0
{% endif %}
"""


class TestRefreshableMVOverExistingTable:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": TABLE_TO_REFRESHABLE_MODEL,
        }

    def test_existing_target_is_filled_by_the_initial_refresh(self, project):
        """
        1. create an empty table model
        2. change it into a refreshable MV: the table is kept as the target and only the view is
           created. No catchup ran, so the view is created without EMPTY and ClickHouse's initial
           refresh fills the table, as before this fix
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1
        assert target_row_count(project, 'hackers') == 0

        results = run_dbt(["run", "--vars", json.dumps({"run_type": "make_refreshable"})])
        assert len(results) == 1
        check_relation_types(
            project.adapter, {"hackers_mv": "materialized_view", "hackers": "table"}
        )
        project.run_sql("system wait view hackers_mv")
        assert target_row_count(project, 'hackers') == 2


class TestAppendRefreshableMVCatchup:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": refreshable_mv_model(append=True),
        }

    def test_no_duplicate_rows(self, project):
        """
        An APPEND view created without EMPTY would insert the query result on top of the backfill,
        both on first creation and when the MVs are recreated by --full-refresh.
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1
        assert target_row_count(project, 'hackers') == 2

        results = run_dbt(["run", "--full-refresh"])
        assert len(results) == 1
        assert target_row_count(project, 'hackers') == 2


class TestNoCatchupRefreshableMV:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": refreshable_mv_model(catchup=False),
        }

    def test_clickhouse_runs_the_initial_refresh(self, project):
        """
        Without catchup dbt creates the target table empty and the view without EMPTY, as before
        this fix, so ClickHouse populates the target with its initial refresh in the background.
        Same on --full-refresh, where the empty backup table is exchanged in before the views
        are recreated.
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        for args in (["run"], ["run", "--full-refresh"]):
            results = run_dbt(args)
            assert len(results) == 1
            project.run_sql("system wait view hackers_mv")
            assert target_row_count(project, 'hackers') == 2


# sleepEachRow keeps the initial refresh running while dbt finishes the model
SLOW_NO_CATCHUP_PERSIST_DOCS_MODEL = """
{{ config(
       materialized='materialized_view',
       engine='MergeTree()',
       order_by='(department)',
       catchup=False,
       persist_docs={"relation": true, "columns": true},
       refreshable={"interval": "AFTER 1 HOUR"}
) }}
select
    department,
    avg(age) as average
from {{ source('raw', 'people') }}
where sleepEachRow(0.4) = 0
group by department
"""

PERSIST_DOCS_SCHEMA_YML = """
version: 2

models:
  - name: hackers
    description: Average age per department
    columns:
      - name: department
        description: The department
      - name: average
        description: The average age
"""


class TestNoCatchupRefreshableMVPersistDocs:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "people.csv": PEOPLE_SEED_CSV,
            "schema.yml": SEED_SCHEMA_YML,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "hackers.sql": SLOW_NO_CATCHUP_PERSIST_DOCS_MODEL,
            "hackers.yml": PERSIST_DOCS_SCHEMA_YML,
        }

    def test_comments_survive_the_initial_refresh(self, project):
        """
        A non-APPEND refresh replaces the target table with one built from the structure the
        target had when the refresh started, so the comments must be in place before the view
        is created. Same on --full-refresh, where the views are recreated over a new table.
        """
        results = run_dbt(["seed"])
        assert len(results) == 1
        for args in (["run"], ["run", "--full-refresh"]):
            results = run_dbt(args)
            assert len(results) == 1
            project.run_sql("system wait view hackers_mv")
            assert target_row_count(project, 'hackers') == 2

            column_comments = project.run_sql(
                f"select name, comment from system.columns"
                f" where database = '{project.test_schema}' and table = 'hackers'",
                fetch="all",
            )
            assert dict(column_comments) == {
                'department': 'The department',
                'average': 'The average age',
            }
            table_comment = project.run_sql(
                f"select comment from system.tables"
                f" where database = '{project.test_schema}' and name = 'hackers'",
                fetch="one",
            )
            assert table_comment[0] == 'Average age per department'
