{% macro clickhouse__get_assert_columns_equivalent(sql) -%}
  {%- set user_defined_columns = model['columns'] -%}

  {%- if not user_defined_columns -%}
      {{ exceptions.raise_contract_error([], []) }}
  {%- endif -%}

  {%- set yaml_columns = user_defined_columns.values() -%}

  {# Apply model query_settings so schema introspection matches runtime types
     (e.g. Nullable results when join_use_nulls=1). Fixes #667. #}
  {%- set query_settings = config.get('query_settings', {}) or {} -%}
  {%- set sql_file_provided_columns = adapter.get_column_schema_from_query(sql, query_settings=query_settings) -%}
  {%- set sql_columns = adapter.format_columns(sql_file_provided_columns) -%}

  {%- if sql_columns|length != yaml_columns|length -%}
    {%- do exceptions.raise_contract_error(yaml_columns, sql_columns) -%}
  {%- endif -%}

  {%- set yaml_type_by_name = {} -%}
  {%- for this_col in yaml_columns -%}
    {%- do yaml_type_by_name.update({this_col['name']: this_col['data_type']}) -%}
  {%- endfor -%}

  {%- set mismatched = [] -%}
  {%- for sql_col in sql_columns -%}
    {%- if sql_col['name'] not in yaml_type_by_name -%}
      {#-- Column with name not found in yaml #}
      {%- do exceptions.raise_contract_error(yaml_columns, sql_columns) -%}
    {%- endif -%}
    {%- if sql_col['data_type'] != yaml_type_by_name[sql_col['name']] -%}
      {%- do mismatched.append(sql_col) -%}
    {%- endif -%}
  {%- endfor -%}

  {#- Retry mismatches in the server's spelling, so equivalent spellings match #}
  {%- if mismatched -%}
    {%- set yaml_types = [] -%}
    {%- for sql_col in mismatched -%}
      {%- do yaml_types.append(yaml_type_by_name[sql_col['name']]) -%}
    {%- endfor -%}
    {%- if mismatched | map(attribute='data_type') | list != adapter.normalize_data_types(yaml_types) -%}
      {#-- Column data types don't match #}
      {%- do exceptions.raise_contract_error(yaml_columns, sql_columns) -%}
    {%- endif -%}
  {%- endif -%}

{% endmacro %}
