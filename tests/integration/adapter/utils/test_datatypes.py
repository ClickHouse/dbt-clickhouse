import pytest
from dbt.tests.adapter.utils.data_types.base_data_type_macro import BaseDataTypeMacro
from dbt.tests.adapter.utils.data_types.test_type_boolean import BaseTypeBoolean
from dbt.tests.adapter.utils.data_types.test_type_float import BaseTypeFloat
from dbt.tests.adapter.utils.data_types.test_type_int import BaseTypeInt
from dbt.tests.adapter.utils.data_types.test_type_numeric import BaseTypeNumeric
from dbt.tests.adapter.utils.data_types.test_type_string import BaseTypeString
from dbt.tests.adapter.utils.data_types.test_type_timestamp import BaseTypeTimestamp

# SEED_*_TYPE: seed column types are wider on v2 until #812 is fixed
from tests.integration.adapter.v2_compatibility import SEED_FLOAT_TYPE, SEED_INT_TYPE

models__bigint_expected_sql = """
select -9223372036854775800 as bigint_col
"""

models__bigint_actual_sql = """
select cast('-9223372036854775800' as {{ type_bigint() }}) as bigint_col
"""


class TestTypeBigInt(BaseDataTypeMacro):
    # Using negative numbers instead since BIGINT on ClickHouse is signed, but the SELECT without a sign
    # will be automatically cast to a UInt64
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "expected.sql": models__bigint_expected_sql,
            "actual.sql": self.interpolate_macro_namespace(
                models__bigint_actual_sql, "type_bigint"
            ),
        }


class TestTypeBoolean(BaseTypeBoolean):
    pass


def _seed_type_as_macro_type(columns, seed_type, macro_type):
    """The `expected` relation is a seed, so its column carries the engine's CSV-inferred type."""
    return [(c[0], macro_type if c[1] == seed_type else c[1], *c[2:]) for c in columns]


class TestTypeFloat(BaseTypeFloat):
    def assert_columns_equal(self, project, expected_cols, actual_cols):
        expected_cols = _seed_type_as_macro_type(expected_cols, SEED_FLOAT_TYPE, 'Float32')
        super().assert_columns_equal(project, expected_cols, actual_cols)


class TestTypeInt(BaseTypeInt):
    def assert_columns_equal(self, project, expected_cols, actual_cols):
        expected_cols = _seed_type_as_macro_type(expected_cols, SEED_INT_TYPE, 'Int32')
        super().assert_columns_equal(project, expected_cols, actual_cols)


class TestTypeNumeric(BaseTypeNumeric):
    pass


class TestTypeString(BaseTypeString):
    pass


class TestTypeTimestamp(BaseTypeTimestamp):
    pass
