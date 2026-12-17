import os

import pytest
from dbt.tests.util import run_dbt

testing_s3 = os.environ.get('DBT_CH_TEST_INCLUDE_S3', '').lower() in ('1', 'true', 'yes')

# dbt core v2 rejects custom model config keys (dbt1060), so `structure` is passed
# as an explicit `clickhouse_s3source` argument instead of a `taxi_s3: {structure: ...}`
# model config. Temporary workaround: once the macro can read the dictionary from
# `config.meta` (https://github.com/ClickHouse/dbt-clickhouse/issues/839), these models
# should set it there again so the model-level path is covered on both engines. The
# former `unique_id: trip_id` was a typo for `unique_key` with no consumers and is dropped.
schema_yaml = """
version: 2

models:
  - name: s3_taxis_source
    description: NY Taxi dataset from S3
    config:
      materialized: table
      order_by: pickup_datetime
  - name: s3_taxis_inc
"""

s3_taxis_source = """
select * from {{ clickhouse_s3source('taxi_s3', path='/trips_4.gz',
    structure=['trip_id UInt32', 'pickup_datetime DateTime']) }} LIMIT 5000
"""

s3_taxis_full_source = """
select * from {{ clickhouse_s3source('taxi_s3', path='/trips_5.gz',
    structure=['trip_id UInt32', 'pickup_datetime DateTime']) }} LIMIT 1000
"""

s3_taxis_external_id_source = """
select * from {{ clickhouse_s3source('taxi_s3', path='/trips_5.gz', external_id='my-external-id') }} LIMIT 1000
"""

s3_taxis_inc = """
{{ config(
    materialized='incremental',
    order_by='pickup_datetime',
    incremental_strategy='delete+insert',
    unique_key='trip_id'
    )
}}

{% if is_incremental() %}
  select * from {{ clickhouse_s3source('taxi_s3', path='/trips_4.gz',
      structure=['trip_id UInt32', 'pickup_datetime DateTime', 'passenger_count UInt8']) }}
    where pickup_datetime > (SELECT addDays(max(pickup_datetime), -2) FROM s3_taxis_inc)
{% else %}
  select trip_id, pickup_datetime, toUInt8(0) as passenger_count from s3_taxis_source
{% endif %}
LIMIT 5000
"""


@pytest.mark.skipif(not testing_s3, reason='Testing S3 disabled')
class TestS3:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            'vars': {
                'taxi_s3': {
                    'bucket': 'datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/',
                    'fmt': 'TabSeparatedWithNames',
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "s3_taxis_source.sql": s3_taxis_source,
            "s3_taxis_inc.sql": s3_taxis_inc,
            "schema.yml": schema_yaml,
        }

    def test_s3_incremental(self, project):
        run_dbt(["run", "--select", "s3_taxis_source.sql"])
        result = project.run_sql("select count() as num_rows from s3_taxis_source", fetch="one")
        assert result[0] == 5000

        run_dbt(["run", "--select", "s3_taxis_inc.sql"])
        result = project.run_sql(
            "select count(), sum(passenger_count) as num_rows from s3_taxis_inc", fetch="one"
        )
        assert result == (5000, 0)

        run_dbt(["run", "--select", "s3_taxis_inc.sql"])
        result = project.run_sql(
            "select count(), sum(passenger_count) as num_rows from s3_taxis_inc", fetch="one"
        )
        assert 5000 < result[0] < 10000
        assert result[1] > 0


@pytest.mark.skipif(not testing_s3, reason='Testing S3 disabled')
class TestS3Bucket:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            'vars': {
                'taxi_s3': {
                    'bucket': 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/',
                    'fmt': 'TabSeparatedWithNames',
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "s3_taxis_source.sql": s3_taxis_full_source,
            "schema.yml": schema_yaml,
        }

    def test_read(self, project):
        run_dbt(["run", "--select", "s3_taxis_source.sql"])
        result = project.run_sql("select count() as num_rows from s3_taxis_source", fetch="one")
        assert result[0] == 1000


class TestS3AwsAccessGlobal:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            'vars': {
                'taxi_s3': {
                    'bucket': 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/',
                    'fmt': 'TabSeparatedWithNames',
                    'aws_access_key_id': 'ABCDEFGHIJKLMNOPQRSTUVWXYZ',
                    'aws_secret_access_key': '1234567890123456789012345678901234567890',
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "s3_taxis_source.sql": s3_taxis_full_source,
            "schema.yml": schema_yaml,
        }

    def test_role_arn_in_compiled_sql(self, project):
        # Only compile, don't run
        result = run_dbt(["compile", "--select", "s3_taxis_source.sql"], expect_pass=True)

        # Assert the SQL contains the expected role_arn function call
        assert (
            ", 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', '1234567890123456789012345678901234567890'"
            in result.results[0].node.compiled_code
        )


class TestS3RoleArnGlobal:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            'vars': {
                'taxi_s3': {
                    'bucket': 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/',
                    'fmt': 'TabSeparatedWithNames',
                    'role_arn': 'arn:aws:iam::123456789012:role/my-role',
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "s3_taxis_source.sql": s3_taxis_full_source,
            "schema.yml": schema_yaml,
        }

    def test_role_arn_in_compiled_sql(self, project):
        # Only compile, don't run
        result = run_dbt(["compile", "--select", "s3_taxis_source.sql"], expect_pass=True)

        # Assert the SQL contains the expected role_arn function call
        assert (
            "extra_credentials(role_arn='arn:aws:iam::123456789012:role/my-role')"
            in result.results[0].node.compiled_code
        )


class TestS3ExternalId:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            'vars': {
                'taxi_s3': {
                    'bucket': 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/',
                    'fmt': 'TabSeparatedWithNames',
                    'role_arn': 'arn:aws:iam::123456789012:role/my-role',
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "s3_taxis_source.sql": s3_taxis_external_id_source,
            "schema.yml": schema_yaml,
        }

    def test_external_id_in_compiled_sql(self, project):
        # Only compile, don't run
        result = run_dbt(["compile", "--select", "s3_taxis_source.sql"], expect_pass=True)

        # Assert the external_id macro argument reaches the compiled SQL
        assert (
            "extra_credentials(role_arn='arn:aws:iam::123456789012:role/my-role', "
            "external_id='my-external-id')" in result.results[0].node.compiled_code
        )
