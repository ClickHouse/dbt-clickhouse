import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

from tests.integration.adapter.v2_compatibility import skip_on_v2

pytestmark = skip_on_v2(
    'source freshness is not implemented in the v2 ClickHouse adapter, see #813'
)

sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    config:
      freshness:
        warn_after: {count: 1, period: hour}
        error_after: {count: 1, period: day}
    tables:
      - name: ts_datetime
        config:
          loaded_at_field: ts
      - name: ts_datetime64
        config:
          loaded_at_field: ts
      - name: ts_timezone
        config:
          loaded_at_field: ts
      - name: ts_nullable
        config:
          loaded_at_field: ts
      - name: ts_query
        config:
          loaded_at_query: "select max(ts) from {{ this }}"
      - name: ts_filtered
        config:
          loaded_at_field: ts
          freshness:
            warn_after: {count: 1, period: hour}
            error_after: {count: 1, period: day}
            filter: id = 1
"""

stale_source_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    config:
      freshness:
        error_after: {count: 1, period: day}
    tables:
      - name: ts_stale
        config:
          loaded_at_field: ts
"""

mixed_sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    config:
      freshness:
        warn_after: {count: 1, period: hour}
        error_after: {count: 1, period: day}
    tables:
      - name: ts_datetime
        config:
          loaded_at_field: ts
      - name: no_loaded_at
"""


def _ago(**delta):
    return (datetime.now(timezone.utc) - timedelta(**delta)).replace(microsecond=0)


def _create_source_table(project, name, ts_type, rows):
    project.run_sql(
        f"create table {project.test_schema}.{name} (id UInt32, ts {ts_type}) "
        "engine = MergeTree order by id"
    )
    values = ', '.join(
        f"({row_id}, {'NULL' if ts is None else f'fromUnixTimestamp({int(ts.timestamp())})'})"
        for row_id, ts in rows
    )
    project.run_sql(f"insert into {project.test_schema}.{name} values {values}")


def _freshness_by_table(project):
    with open(Path(project.project_root) / 'target' / 'sources.json') as f:
        results = json.load(f)['results']
    return {result['unique_id'].split('.')[-1]: result for result in results}


def _status(result):
    # dbt core v2 writes the statuses capitalized ("Warn")
    return result['status'].lower()


def _max_loaded_at(result):
    return datetime.fromisoformat(result['max_loaded_at'].replace('Z', '+00:00'))


class TestSourceFreshness:
    @pytest.fixture(scope="class")
    def models(self):
        return {"sources.yml": sources_yml}

    def test_loaded_at_statuses(self, project):
        expected = {
            'ts_datetime': ('warn', _ago(hours=3)),
            'ts_datetime64': ('warn', _ago(hours=3)),
            'ts_timezone': ('warn', _ago(hours=2)),
            'ts_nullable': ('warn', _ago(minutes=90)),
            'ts_query': ('pass', _ago(minutes=30)),
            'ts_filtered': ('pass', _ago(minutes=30)),
        }
        loaded_at = {name: ts for name, (_, ts) in expected.items()}
        _create_source_table(project, 'ts_datetime', 'DateTime', [(1, loaded_at['ts_datetime'])])
        _create_source_table(
            project, 'ts_datetime64', 'DateTime64(3)', [(1, loaded_at['ts_datetime64'])]
        )
        _create_source_table(
            project, 'ts_timezone', "DateTime('America/New_York')", [(1, loaded_at['ts_timezone'])]
        )
        _create_source_table(
            project, 'ts_nullable', 'Nullable(DateTime)', [(1, None), (2, loaded_at['ts_nullable'])]
        )
        _create_source_table(project, 'ts_query', 'DateTime', [(1, loaded_at['ts_query'])])
        _create_source_table(
            project,
            'ts_filtered',
            'DateTime',
            [(1, loaded_at['ts_filtered']), (2, _ago(minutes=1))],
        )

        run_dbt(['source', 'freshness'])

        results = _freshness_by_table(project)
        assert set(results) == set(expected)
        for name, (status, max_loaded_at) in expected.items():
            assert _status(results[name]) == status, name
            assert _max_loaded_at(results[name]) == max_loaded_at, name


class TestSourceFreshnessStale:
    @pytest.fixture(scope="class")
    def models(self):
        return {"sources.yml": stale_source_yml}

    def test_stale_source_errors(self, project):
        _create_source_table(project, 'ts_stale', 'DateTime', [(1, _ago(days=2))])

        run_dbt(['source', 'freshness'], expect_pass=False)

        assert _status(_freshness_by_table(project)['ts_stale']) == 'error'


class TestSourceFreshnessWithoutLoadedAt:
    """A source with neither loaded_at_field nor loaded_at_query fails on its own: the
    adapter has no metadata-based freshness, and the other sources are still measured."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"sources.yml": mixed_sources_yml}

    def test_source_without_loaded_at_fails_alone(self, project):
        _create_source_table(project, 'ts_datetime', 'DateTime', [(1, _ago(minutes=30))])
        _create_source_table(project, 'no_loaded_at', 'DateTime', [(1, _ago(minutes=30))])

        _, output = run_dbt_and_capture(['source', 'freshness'], expect_pass=False)

        assert 'metadata-based freshness' in output
        results = _freshness_by_table(project)
        assert _status(results['ts_datetime']) == 'pass'
        assert 'no_loaded_at' not in results
