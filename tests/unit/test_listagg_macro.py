import pytest
from dbt_common.exceptions import CompilationError


def _listagg(macros, order_by_clause):
    return macros.call('clickhouse__listagg', 'string_text', "'_|_'", order_by_clause, None)


@pytest.mark.parametrize(
    'order_by_clause',
    [
        'ORDER BY col1, col2',
        'order by col1,col2',
        'ORDER BY col1 , col2',
        'ORDER BY col1 DESC, col2 ASC',
        'ORDER BY coalesce(col1,0), col2',
    ],
)
def test_multiple_order_by_fields_raise(macros, order_by_clause):
    with pytest.raises(CompilationError, match='does not support multiple order by fields'):
        _listagg(macros, order_by_clause)


@pytest.mark.parametrize(
    'order_by_clause, sort_function, field',
    [
        ('ORDER BY col1', 'arraySort', 'col1'),
        ('ORDER BY col1 DESC', 'arrayReverseSort', 'col1'),
        ('ORDER BY coalesce(col1,0) DESC', 'arrayReverseSort', 'coalesce(col1,0)'),
        ('ORDER BY [col1,col2]', 'arraySort', '[col1,col2]'),
        ("ORDER BY col1||','||col2", 'arraySort', "col1||','||col2"),
    ],
)
def test_single_order_by_field(macros, order_by_clause, sort_function, field):
    rendered = _listagg(macros, order_by_clause)
    assert f'{sort_function}(' in rendered
    assert f'array_agg({field})' in rendered
