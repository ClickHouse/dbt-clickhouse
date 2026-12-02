import json

import pytest
from dbt.tests.adapter.basic.test_adapter_methods import BaseAdapterMethod
from dbt.tests.util import run_dbt


class TestBaseAdapterMethod(BaseAdapterMethod):
    pass


class TestBaseCaching(BaseAdapterMethod):
    pass


# Exercise the same Jinja adapter method used by dbt packages.
assert_schema_exists_macro = """
{% macro assert_schema_exists(schema, expected, database=none) %}
  {% set exists = adapter.check_schema_exists(database, schema) %}
  {% if exists != expected %}
    {{ exceptions.raise_compiler_error(
        "check_schema_exists(" ~ schema ~ ") returned " ~ exists ~ ", expected " ~ expected) }}
  {% endif %}
{% endmacro %}
"""


class TestCheckSchemaExists:
    @pytest.fixture(scope="class")
    def macros(self):
        return {"assert_schema_exists.sql": assert_schema_exists_macro}

    @pytest.mark.parametrize('database_case', ['matching', 'different', 'omitted', 'empty'])
    @pytest.mark.parametrize('expected', [True, False], ids=['existing', 'missing'])
    def test_check_schema_exists(self, project, database_case, expected):
        existing_schema = project.test_schema
        missing_schema = f'{existing_schema}_missing'
        schema = existing_schema if expected else missing_schema
        args = {"schema": schema, "expected": expected}
        if database_case == 'matching':
            args['database'] = schema
        elif database_case == 'different':
            args['database'] = missing_schema if expected else existing_schema
        elif database_case == 'empty':
            args['database'] = ''

        run_dbt(["run-operation", "assert_schema_exists", "--args", json.dumps(args)])
