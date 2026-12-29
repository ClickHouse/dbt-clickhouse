{#- dbt's length, position and right count characters. ClickHouse's functions of the same
    names count bytes, so they use the UTF8 variants. -#}

{% macro clickhouse__length(expression) -%}
    lengthUTF8({{ expression }})
{%- endmacro %}


{% macro clickhouse__position(substring_text, string_text) -%}
    positionUTF8({{ string_text }}, {{ substring_text }})
{%- endmacro %}


{#- rightUTF8 does not accept FixedString, so the argument goes through toString first -#}
{% macro clickhouse__right(string_text, length_expression) -%}
    rightUTF8(toString({{ string_text }}), {{ length_expression }})
{%- endmacro %}
