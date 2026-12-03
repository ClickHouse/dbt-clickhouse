import pytest
from dbt.tests.adapter.utils import base_utils
from dbt.tests.adapter.utils.fixture_length import (
    seeds__data_length_csv,
)
from dbt.tests.adapter.utils.fixture_position import (
    seeds__data_position_csv,
)
from dbt.tests.adapter.utils.fixture_right import (
    seeds__data_right_csv,
)
from dbt.tests.adapter.utils.test_length import BaseLength
from dbt.tests.adapter.utils.test_position import BasePosition
from dbt.tests.adapter.utils.test_right import BaseRight

# dbt's length, position and right count characters. These rows have multibyte
# UTF-8 characters, where ClickHouse's length, position and right count bytes.


class TestLengthMultibyte(BaseLength):
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "data_length.csv": seeds__data_length_csv + "naïve,5\nZoë,3\n日本語,3\n",
        }


class TestPositionMultibyte(BasePosition):
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "data_position.csv": seeds__data_position_csv + "v,naïve,4\n語,日本語,3\n",
        }


class TestRightMultibyte(BaseRight):
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "data_right.csv": seeds__data_right_csv + "naïve,4,aïve\n日本語,2,本語\n",
        }


models__test_right_fixed_string_sql = """
select
    {{ right("toFixedString('abc', 3)", 2) }} as actual,
    'bc' as expected
"""

models__test_right_fixed_string_yml = """
version: 2
models:
  - name: test_right_fixed_string
    data_tests:
      - assert_equal:
          actual: actual
          expected: expected
"""


class TestRightFixedString(base_utils.BaseUtils):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "test_right_fixed_string.yml": models__test_right_fixed_string_yml,
            "test_right_fixed_string.sql": models__test_right_fixed_string_sql,
        }
