from dbt.tests.adapter.dbt_show.test_dbt_show import BaseShowLimit, BaseShowSqlHeader

from tests.integration.adapter.v2_compatibility import skip_on_v2

# `dbt show` works on dbt core v2 (rows are printed), but these upstream tests
# assert on the in-process Python result objects (`results[0].agate_table`,
# `results.args`), which the v2 subprocess shim cannot reconstruct from
# run_results.json. This is a harness limitation, not a v2 defect.
pytestmark = skip_on_v2(
    'asserts on in-process agate result objects; N/A for the v2 subprocess shim',
)


class TestShowLimit(BaseShowLimit):
    pass


class TestShowSqlHeader(BaseShowSqlHeader):
    pass
