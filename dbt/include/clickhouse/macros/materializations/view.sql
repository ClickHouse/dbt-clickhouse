{%- materialization view, adapter='clickhouse' -%}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='view') -%}

  {%- set replaces_table = existing_relation is not none and existing_relation.is_table -%}
  {%- set exchange_table = replaces_table and existing_relation.can_exchange -%}
  {% if exchange_table %}
    {%- set backup_relation = make_backup_relation(target_relation, 'view') -%}
    {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  {% endif %}

  {% set grant_config = config.get('grants') %}

  {#- Replacing a table drops its data, which may not be rebuildable (e.g. incremental history). -#}
  {% if replaces_table and not should_full_refresh() %}
    {{ exceptions.relation_wrong_type(existing_relation, 'view') }}
  {% endif %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if existing_relation is none %}
    {{ log('Creating new relation ' + target_relation.name )}}
  {% else %}
    {{ log('Relation ' + target_relation.name + ' already exists, replacing it' )}}
    {{ clickhouse__drop_associated_mv_if_it_was_automatically_created(target_relation) }}
  {% endif %}

  {% if exchange_table %}
    -- CREATE OR REPLACE VIEW cannot replace a table (ClickHouse 27.1+). Build the view under the
    -- backup name and exchange it in, so the table is kept if the view fails to build.
    {{ drop_relation_if_exists(preexisting_backup_relation) }}
    {% call statement('main') -%}
      {{ get_create_view_as_sql(backup_relation, sql) }}
    {%- endcall %}
    {#- target_relation, unlike the cached existing_relation, honours disable_on_cluster -#}
    {% do exchange_tables_atomic(backup_relation, target_relation) %}
    {{ drop_relation_if_exists(backup_relation.incorporate(type='table')) }}
  {% else %}
    {% if replaces_table or (existing_relation is not none and not adapter.supports_atomic_exchange()) %}
      -- Drop first where CREATE OR REPLACE cannot be used: over a table that cannot be exchanged,
      -- or over any object without renameat2(RENAME_EXCHANGE) support (e.g. on NFS).
      {{ drop_relation_if_exists(existing_relation) }}
    {% endif %}
    {% call statement('main') -%}
      {{ get_create_view_as_sql(target_relation, sql) }}
    {%- endcall %}
  {% endif %}

  -- cleanup
  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {{ adapter.commit() }}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{%- endmaterialization -%}


{% macro get_sql_security_clause(relation) %}
  {% set sql_security = config.get('sql_security') %}
  {% if sql_security -%}
    {% if sql_security == 'definer' -%}
    {%- set definer = config.require('definer') -%}
      {% if not definer -%}
        {{ exceptions.raise_compiler_error("Invalid config parameter `definer`. No value was provided.") }}
      {%- endif %}
      DEFINER = {{ definer }} SQL SECURITY DEFINER
    {%- elif sql_security == 'invoker' %}
    SQL SECURITY INVOKER
    {%- else %}
      {{ exceptions.raise_compiler_error("Invalid config parameter `sql_security`. Got: `" + sql_security + "`, but only definer | invoker allowed.") }}
    {%- endif %}
  {%- endif %}
{%- endmacro -%}


{% macro clickhouse__create_view_as(relation, sql) -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {{ sql_header if sql_header is not none }}

  create or replace view {{ relation.include(database=False) }} {{ on_cluster_clause(relation) }}
    {{ get_sql_security_clause(relation) }}
    {% set contract_config = config.get('contract') %}
    {% if contract_config.enforced %}
      {{ get_assert_columns_equivalent(sql) }}
    {%- endif %}
  as (
    {{ sql }}
    {{ adapter.get_model_query_settings(model) }}
  )
      {% if model.get('config').get('materialized') == 'view' %}
      {{ adapter.get_model_settings(model, config.get('engine', default='MergeTree')) }}
    {%- endif %}

{%- endmacro %}
