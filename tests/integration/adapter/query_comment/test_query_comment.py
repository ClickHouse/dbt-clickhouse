from dbt.tests.adapter.query_comment.test_query_comment import (
    BaseEmptyQueryComments,
    BaseMacroArgsQueryComments,
    BaseMacroInvalidQueryComments,
    BaseMacroQueryComments,
    BaseNullQueryComments,
    BaseQueryComments,
)

from tests.integration.adapter.v2_compatibility import skip_on_v2


class TestQueryComments(BaseQueryComments):
    pass


class TestMacroQueryComments(BaseMacroQueryComments):
    pass


class TestMacroArgsQueryComments(BaseMacroArgsQueryComments):
    pass


@skip_on_v2(
    'dbt core v2 validates the raw query-comment template only, so a macro-rendered '
    '"*/" is not rejected: https://github.com/dbt-labs/dbt/issues/16630',
)
class TestMacroInvalidQueryComments(BaseMacroInvalidQueryComments):
    pass


@skip_on_v2(
    'dbt core v2 reads `query-comment: null` as a missing key and keeps the default '
    'comment: https://github.com/dbt-labs/dbt/issues/17166',
)
class TestNullQueryComments(BaseNullQueryComments):
    pass


class TestEmptyQueryComments(BaseEmptyQueryComments):
    pass
