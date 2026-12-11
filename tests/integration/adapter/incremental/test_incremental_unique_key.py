import pytest
from dbt.artifacts.schemas.results import RunStatus
from dbt.tests.adapter.incremental.test_incremental_unique_id import (
    BaseIncrementalUniqueKey,
    models__duplicated_unary_unique_key_list_sql,
    models__empty_str_unique_key_sql,
    models__empty_unique_key_list_sql,
    models__no_unique_key_sql,
    models__nontyped_trinary_unique_key_list_sql,
    models__not_found_unique_key_list_sql,
    models__not_found_unique_key_sql,
    models__str_unique_key_sql,
    models__trinary_unique_key_list_sql,
    models__unary_unique_key_list_sql,
)
from dbt.tests.util import run_dbt

from tests.integration.adapter.v2_compatibility import skip_on_v2

models__expected__one_str__overwrite_sql = """
{{
    config(
        materialized='table'
    )
}}

select
    'CT' as state,
    'Hartford' as county,
    'Hartford' as city,
    toDate('2022-02-14') as last_visit_date
union all
select 'MA','Suffolk','Boston',toDate('2020-02-12')
union all
select 'NJ','Mercer','Trenton',toDate('2022-01-01')
union all
select 'NY','Kings','Brooklyn',toDate('2021-04-02')
union all
select 'NY','New York','Manhattan',toDate('2021-04-01')
union all
select 'PA','Philadelphia','Philadelphia',toDate('2021-05-21')
union all
select 'CO','Denver','',toDate('2021-06-18')
"""


models__expected__unique_key_list__inplace_overwrite_sql = """
{{
    config(
        materialized='table'
    )
}}

select
    'CT' as state,
    'Hartford' as county,
    'Hartford' as city,
    toDate('2022-02-14') as last_visit_date
union all
select 'MA','Suffolk','Boston',toDate('2020-02-12')
union all
select 'NJ','Mercer','Trenton',toDate('2022-01-01')
union all
select 'NY','Kings','Brooklyn',toDate('2021-04-02')
union all
select 'NY','New York','Manhattan',toDate('2021-04-01')
union all
select 'PA','Philadelphia','Philadelphia',toDate('2021-05-21')
union all
select 'CO','Denver','',toDate('2021-06-18')
"""


class TestIncrementalUniqueKey(BaseIncrementalUniqueKey):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "trinary_unique_key_list.sql": models__trinary_unique_key_list_sql,
            "nontyped_trinary_unique_key_list.sql": models__nontyped_trinary_unique_key_list_sql,
            "unary_unique_key_list.sql": models__unary_unique_key_list_sql,
            "not_found_unique_key.sql": models__not_found_unique_key_sql,
            "empty_unique_key_list.sql": models__empty_unique_key_list_sql,
            "no_unique_key.sql": models__no_unique_key_sql,
            "empty_str_unique_key.sql": models__empty_str_unique_key_sql,
            "str_unique_key.sql": models__str_unique_key_sql,
            "duplicated_unary_unique_key_list.sql": models__duplicated_unary_unique_key_list_sql,
            "not_found_unique_key_list.sql": models__not_found_unique_key_list_sql,
            "expected": {
                "one_str__overwrite.sql": models__expected__one_str__overwrite_sql,
                "unique_key_list__inplace_overwrite.sql": models__expected__unique_key_list__inplace_overwrite_sql,
            },
        }


missing_unique_key_sql = """
{{{{ config(materialized='incremental', incremental_strategy='{strategy}') }}}}
select 1 as id
"""


@skip_on_v2('v2 lacks the 1.10.4 incremental strategy changes (#802), tracked in #830')
class TestIncrementalMissingUniqueKey:
    """An explicit strategy that needs a unique_key must fail instead of silently appending."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "legacy.sql": missing_unique_key_sql.format(strategy="legacy"),
            "delete_insert.sql": missing_unique_key_sql.format(strategy="delete+insert"),
        }

    def test_missing_unique_key_fails(self, project):
        results = run_dbt(["run"], expect_pass=False)
        assert len(results) == 2
        for result in results:
            assert result.status == RunStatus.Error
            assert "requires a non-empty 'unique_key'" in result.message
