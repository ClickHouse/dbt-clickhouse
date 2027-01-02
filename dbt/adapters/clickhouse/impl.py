import csv
import io
import json
import threading
from dataclasses import dataclass
from datetime import datetime
from multiprocessing.context import SpawnContext
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Union,
)

from dbt.adapters.base import AdapterConfig, available
from dbt.adapters.base.impl import BaseAdapter, ConstraintSupport
from dbt.adapters.base.relation import BaseRelation, InformationSchema
from dbt.adapters.capability import Capability, CapabilityDict, CapabilitySupport, Support
from dbt.adapters.clickhouse.cache import ClickHouseRelationsCache
from dbt.adapters.clickhouse.column import ClickHouseColumn, ClickHouseColumnChanges
from dbt.adapters.clickhouse.connections import ClickHouseConnectionManager
from dbt.adapters.clickhouse.dbclient import ND_MUTATION_SETTING
from dbt.adapters.clickhouse.errors import (
    schema_change_fail_error,
)
from dbt.adapters.clickhouse.logger import logger
from dbt.adapters.clickhouse.query import escape_str, quote_identifier
from dbt.adapters.clickhouse.relation import ClickHouseRelation, ClickHouseRelationType
from dbt.adapters.clickhouse.util import compare_versions, engine_can_atomic_exchange
from dbt.adapters.contracts.relation import Path, RelationConfig
from dbt.adapters.events.types import ConstraintNotSupported
from dbt.adapters.sql import SQLAdapter
from dbt_common.contracts.constraints import ConstraintType, ModelLevelConstraint
from dbt_common.events.functions import warn_or_error
from dbt_common.exceptions import (
    DbtDatabaseError,
    DbtInternalError,
    DbtRuntimeError,
    NotImplementedError,
)
from dbt_common.utils import filter_null_values

if TYPE_CHECKING:
    import agate

GET_CATALOG_MACRO_NAME = 'get_catalog'

MERGETREE_EXCLUSIVE_SETTINGS = {'replicated_deduplication_window'}


@dataclass
class ClickHouseConfig(AdapterConfig):
    engine: str = 'MergeTree()'
    force_on_cluster: Optional[bool] = False
    order_by: Optional[Union[List[str], str]] = 'tuple()'
    partition_by: Optional[Union[List[str], str]] = None
    sharding_key: Optional[Union[List[str], str]] = 'rand()'
    ttl: Optional[Union[List[str], str]] = None


class ClickHouseAdapter(SQLAdapter):
    Relation = ClickHouseRelation
    Column = ClickHouseColumn
    ConnectionManager = ClickHouseConnectionManager
    AdapterSpecificConfigs = ClickHouseConfig

    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.ENFORCED,
        ConstraintType.not_null: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.unique: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.primary_key: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_SUPPORTED,
    }

    _capabilities: CapabilityDict = CapabilityDict(
        {
            Capability.SchemaMetadataByRelations: CapabilitySupport(support=Support.Full),
            Capability.TableLastModifiedMetadata: CapabilitySupport(support=Support.Unsupported),
        }
    )

    def __init__(self, config, mp_context: SpawnContext):
        BaseAdapter.__init__(self, config, mp_context)
        self.cache = ClickHouseRelationsCache()
        # Each dbt thread runs one model at a time, so staging relations are tracked per thread
        self._staging = threading.local()

    @classmethod
    def date_function(cls):
        return 'now()'

    @classmethod
    def convert_text_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return 'String'

    @classmethod
    def convert_number_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        import agate

        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        # We match these type to the Column.TYPE_LABELS for consistency
        return 'Float32' if decimals else 'Int32'

    @classmethod
    def convert_boolean_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return 'Bool'

    @classmethod
    def convert_datetime_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return 'DateTime'

    @classmethod
    def convert_date_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return 'Date'

    @classmethod
    def convert_time_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        raise NotImplementedError('`convert_time_type` is not implemented for this adapter!')

    @available.parse(lambda *a, **k: {})
    def get_clickhouse_cluster_name(self):
        conn = self.connections.get_if_exists()
        if conn.credentials.cluster:
            return f'"{conn.credentials.cluster}"'

    @available.parse(lambda *a, **k: {})
    def get_clickhouse_local_suffix(self):
        conn = self.connections.get_if_exists()
        suffix = conn.credentials.local_suffix
        if suffix:
            if suffix.startswith('_'):
                return f'{suffix}'
            return f'_{suffix}'
        return ''

    @available.parse(lambda *a, **k: {})
    def get_clickhouse_local_db_prefix(self):
        conn = self.connections.get_if_exists()
        prefix = conn.credentials.local_db_prefix
        if prefix:
            if prefix.endswith('_'):
                return f'{prefix}'
            return f'{prefix}_'
        return ''

    @available
    def clickhouse_db_engine_clause(self):
        conn = self.connections.get_if_exists()
        if conn and conn.credentials.database_engine:
            return f'ENGINE {conn.credentials.database_engine}'
        return ''

    @available
    def is_before_version(self, version: str) -> bool:
        conn = self.connections.get_if_exists()
        if conn:
            server_version = conn.handle.server_version
            return compare_versions(version, server_version) > 0
        return False

    @available
    def is_at_or_after_version(self, version: str) -> bool:
        """True if the server version is at or after (inclusive) the given version."""
        conn = self.connections.get_if_exists()
        if conn:
            server_version = conn.handle.server_version
            return compare_versions(server_version, version) >= 0
        return False

    @available.parse_none
    def supports_atomic_exchange(self) -> bool:
        conn = self.connections.get_if_exists()
        return conn and conn.handle.atomic_exchange

    @available.parse_none
    def can_exchange(self, schema: str, rel_type: str) -> bool:
        if rel_type != 'table' or not schema or not self.supports_atomic_exchange():
            return False
        ch_db = self.get_ch_database(schema)
        return ch_db and engine_can_atomic_exchange(ch_db.engine)

    @available.parse_none
    def should_on_cluster(
        self,
        materialized: str = '',
        engine: str = '',
        relation: Optional[ClickHouseRelation] = None,
    ) -> bool:
        if relation is not None:
            return relation.should_on_cluster
        conn = self.connections.get_if_exists()
        if conn and conn.credentials.cluster:
            return ClickHouseRelation.get_on_cluster(
                cluster=conn.credentials.cluster, database_engine=conn.credentials.database_engine
            )
        return ClickHouseRelation.get_on_cluster()

    @available
    def render_event_time_filter(
        self, field_name: str, start: Optional[datetime], end: Optional[datetime]
    ) -> str:
        return ClickHouseRelation.render_event_time_filter(field_name, start, end)

    @available.parse_none
    def calculate_incremental_strategy(self, strategy: str, unique_key: Optional[str]) -> str:
        if not strategy or strategy == 'default':
            if not unique_key:
                return 'append'
            conn = self.connections.get_if_exists()
            strategy = 'delete_insert' if conn.handle.use_lw_deletes else 'legacy'
        strategy = strategy.replace('+', '_')
        return strategy

    @available.parse_none
    def validate_incremental_strategy(
        self,
        strategy: str,
        predicates: list,
        unique_key: str,
        partition_by: str,
    ) -> None:
        conn = self.connections.get_if_exists()
        if strategy not in ('legacy', 'append', 'delete_insert', 'insert_overwrite', 'microbatch'):
            raise DbtRuntimeError(
                f"The incremental strategy '{strategy}' is not valid for ClickHouse."
            )
        if strategy in ('delete_insert', 'microbatch') and not conn.handle.has_lw_deletes:
            raise DbtRuntimeError(
                f"'{strategy}' strategy requires lightweight deletes, but the required setting "
                f"'{ND_MUTATION_SETTING}' could not be enabled on this ClickHouse server "
                "(see the warnings logged at connection time)."
            )
        if strategy in ('legacy', 'delete_insert', 'microbatch') and not unique_key:
            raise DbtRuntimeError(f"'{strategy}' strategy requires a non-empty 'unique_key'.")
        if strategy not in ('delete_insert', 'microbatch') and predicates:
            raise DbtRuntimeError(
                f"Cannot apply incremental predicates with '{strategy}' strategy."
            )
        if strategy == 'insert_overwrite' and not partition_by:
            raise DbtRuntimeError(
                f"'{strategy}' strategy requires non-empty 'partition_by'. Current partition_by is {partition_by}."
            )
        if strategy == 'insert_overwrite' and unique_key:
            raise DbtRuntimeError(f"'{strategy}' strategy does not support unique_key.")

    @available.parse_none
    def check_incremental_schema_changes(
        self,
        on_schema_change,
        existing,
        target_sql,
        materialization: str = 'incremental',
        query_settings: Optional[Dict[str, Any]] = None,
    ) -> ClickHouseColumnChanges:
        if on_schema_change not in ('fail', 'ignore', 'append_new_columns', 'sync_all_columns'):
            raise DbtRuntimeError(
                "Only `fail`, `ignore`, `append_new_columns`, and `sync_all_columns` supported for `on_schema_change`."
            )

        source = self.get_columns_in_relation(existing)
        source_map = {column.name: column for column in source}
        target = self.get_column_schema_from_query(target_sql, query_settings=query_settings)
        target_map = {column.name: column for column in target}

        source_not_in_target = [column for column in source if column.name not in target_map.keys()]
        target_not_in_source = [column for column in target if column.name not in source_map.keys()]
        target_in_source = [column for column in target if column.name in source_map.keys()]
        changed_data_types = []
        for column in target_in_source:
            source_column = source_map.get(column.name)
            # Not `dtype`, which leaves out the Nullable and LowCardinality wrappers
            if source_column is not None and column.data_type != source_column.data_type:
                changed_data_types.append(column)

        clickhouse_column_changes = ClickHouseColumnChanges(
            columns_to_add=target_not_in_source,
            columns_to_drop=source_not_in_target,
            columns_to_modify=changed_data_types,
            on_schema_change=on_schema_change,
        )

        if clickhouse_column_changes.has_conflicting_changes:

            def format_column_names(columns) -> List[str]:
                return [str(col) for col in columns]

            raise DbtRuntimeError(
                schema_change_fail_error.format(
                    materialization,
                    'on_schema_change' if materialization != 'table' else 'mv_on_schema_change',
                    format_column_names(source_not_in_target),
                    format_column_names(target_not_in_source),
                    format_column_names(changed_data_types),
                )
            )

        return clickhouse_column_changes

    @available.parse_none
    def s3source_clause(
        self,
        config_name: str,
        s3_model_config: dict,
        bucket: str,
        path: str,
        fmt: str,
        structure: Union[str, list, dict],
        aws_access_key_id: str,
        aws_secret_access_key: str,
        role_arn: str,
        compression: str = '',
        external_id: str = '',
    ) -> str:
        s3config = {**self.config.vars.vars.get(config_name, {}), **s3_model_config}

        structure = structure or s3config.get('structure', '')
        struct = ''
        if structure:
            if isinstance(structure, dict):
                cols = [f'{name} {col_type}' for name, col_type in structure.items()]
                struct = f", '{','.join(cols)}'"
            elif isinstance(structure, list):
                struct = f", '{','.join(structure)}'"
            else:
                struct = f",'{structure}'"

        fmt = fmt or s3config.get('fmt', '')

        bucket = bucket or s3config.get('bucket', '')
        path = path or s3config.get('path', '')
        url = bucket.replace('https://', '')
        if path:
            if bucket and path and not bucket.endswith('/') and not bucket.startswith('/'):
                path = f'/{path}'
            url = f'{url}{path}'.replace('//', '/')
        url = f'https://{url}'
        aws_access_key_id = aws_access_key_id or s3config.get('aws_access_key_id', '')
        aws_secret_access_key = aws_secret_access_key or s3config.get('aws_secret_access_key', '')
        access = ''
        if aws_access_key_id and not aws_secret_access_key:
            raise DbtRuntimeError('S3 aws_access_key_id specified without aws_secret_access_key')
        if aws_secret_access_key and not aws_access_key_id:
            raise DbtRuntimeError('S3 aws_secret_access_key specified without aws_access_key_id')
        if aws_access_key_id:
            access = f", '{aws_access_key_id}', '{aws_secret_access_key}'"

        comp = compression or s3config.get('compression', '')
        if comp:
            if not struct:
                struct = ", ''"
            comp = f", '{comp}'"

        extra_credentials = ''
        role_arn = role_arn or s3config.get('role_arn', '')
        external_id = external_id or s3config.get('external_id', '')
        if external_id and not role_arn:
            raise DbtRuntimeError('S3 external_id specified without role_arn')
        if role_arn:
            ext_id = f", external_id='{external_id}'" if external_id else ''
            extra_credentials = f", extra_credentials(role_arn='{role_arn}'{ext_id})"

        return f"s3('{url}'{access}, '{fmt}'{struct}{comp}{extra_credentials})"

    def drop_schema(self, relation: BaseRelation) -> None:
        super().drop_schema(relation)
        conn = self.connections.get_if_exists()
        if conn:
            conn.handle.database_dropped(relation.schema)

    def _make_match_kwargs(self, database: str, schema: str, identifier: str) -> Dict[str, str]:
        return filter_null_values(
            {
                "database": database,
                "identifier": identifier,
            }
        )

    def list_relations_without_caching(
        self, schema_relation: ClickHouseRelation
    ) -> List[ClickHouseRelation]:
        kwargs = {'schema_relation': schema_relation}
        results = self.execute_macro('list_relations_without_caching', kwargs=kwargs)
        conn_supports_exchange = self.supports_atomic_exchange()

        cluster_configured = bool(self.get_clickhouse_cluster_name())

        relations = []
        for row in results:
            (
                name,
                schema,
                type_info,
                db_engine,
                mvs_pointing_to_it,
                is_refreshable,
                refreshable_append,
                on_cluster,
            ) = row
            if type_info == 'materialized_view':
                rel_type = ClickHouseRelationType.MaterializedView
            elif type_info == 'view':
                rel_type = ClickHouseRelationType.View
            elif type_info == 'dictionary':
                rel_type = ClickHouseRelationType.Dictionary
            else:
                rel_type = ClickHouseRelationType.Table
            can_exchange = (
                conn_supports_exchange
                and rel_type == ClickHouseRelationType.Table
                and engine_can_atomic_exchange(db_engine)
            )
            can_on_cluster = (cluster_configured or on_cluster >= 1) and db_engine != 'Replicated'

            relation = self.Relation.create(
                database='',
                schema=schema,
                identifier=name,
                type=rel_type,
                can_exchange=can_exchange,
                can_on_cluster=can_on_cluster,
                mvs_pointing_to_it=json.loads(mvs_pointing_to_it) or [],
                is_refreshable=bool(is_refreshable),
                refreshable_append=bool(refreshable_append),
            )
            relations.append(relation)

        return relations

    def get_relation(self, database: Optional[str], schema: str, identifier: str):
        return super().get_relation('', schema, identifier)

    def pre_model_hook(self, config):
        self._staging.relations = []
        return self._staging.relations

    def post_model_hook(self, config, context):
        # A relation still registered here was not dropped by the materialization, because a
        # statement after its creation failed. A failed drop must not hide the original error.
        for relation in list(context or []):
            try:
                self.drop_relation(relation)
            except Exception as exp:
                logger.warning(f'Failed to drop staging relation {relation}: {exp}')
        self._staging.relations = []

    @available.parse_none
    def register_staging_relation(self, relation: BaseRelation) -> None:
        """Drop this relation after the model runs, unless the materialization drops it first."""
        relations = getattr(self._staging, 'relations', None)
        if relations is not None:
            relations.append(relation)

    @available.parse_none
    def unregister_staging_relation(self, relation: BaseRelation) -> None:
        """Call after the materialization dropped the relation itself."""
        relations = getattr(self._staging, 'relations', None)
        if relations and relation in relations:
            relations.remove(relation)

    @available.parse_none
    def get_ch_database(self, schema: str):
        try:
            results = self.execute_macro('clickhouse__get_database', kwargs={'database': schema})
            if len(results.rows):
                return ClickHouseDatabase(**results.rows[0])
            return None
        except DbtRuntimeError:
            return None

    def get_catalog(
        self,
        relation_configs: Iterable[RelationConfig],
        used_schemas: FrozenSet[Tuple[str, str]],
    ) -> Tuple["agate.Table", List[Exception]]:
        from dbt_common.clients.agate_helper import empty_table

        relations = self._get_catalog_relations(relation_configs)
        schemas = set(relation.schema for relation in relations)
        if schemas:
            catalog = self._get_one_catalog(InformationSchema(Path()), schemas, used_schemas)
        else:
            catalog = empty_table()
        return catalog, []

    def get_filtered_catalog(
        self,
        relation_configs: Iterable[RelationConfig],
        used_schemas: FrozenSet[Tuple[str, str]],
        relations: Optional[Set[BaseRelation]] = None,
    ):
        if (
            relations is None
            or len(relations) > self.MAX_SCHEMA_METADATA_RELATIONS
            or not self.supports(Capability.SchemaMetadataByRelations)
        ):
            catalog, exceptions = self.get_catalog(relation_configs, used_schemas)
        else:
            catalog, exceptions = self.get_catalog_by_relations(used_schemas, relations)

        if relations and catalog:
            relation_map = {(r.schema, r.identifier) for r in relations}

            def in_map(row: "agate.Row"):
                s = _expect_row_value("table_schema", row)
                i = _expect_row_value("table_name", row)
                return (s, i) in relation_map

            catalog = catalog.where(in_map)
        return catalog, exceptions

    def get_rows_different_sql(
        self,
        relation_a: ClickHouseRelation,
        relation_b: ClickHouseRelation,
        column_names: Optional[List[str]] = None,
        except_operator: Optional[str] = None,
    ) -> str:
        names: List[str]
        if column_names is None:
            columns = self.get_columns_in_relation(relation_a)
            names = sorted((self.quote(c.name) for c in columns))
        else:
            names = sorted((self.quote(n) for n in column_names))

        alias_a = 'ta'
        alias_b = 'tb'
        columns_csv_a = ', '.join([f'{alias_a}.{name}' for name in names])
        columns_csv_b = ', '.join([f'{alias_b}.{name}' for name in names])
        join_condition = ' AND '.join([f'{alias_a}.{name} = {alias_b}.{name}' for name in names])
        first_column = names[0]

        # Clickhouse doesn't have an EXCEPT operator
        sql = COLUMNS_EQUAL_SQL.format(
            alias_a=alias_a,
            alias_b=alias_b,
            first_column=first_column,
            columns_a=columns_csv_a,
            columns_b=columns_csv_b,
            join_condition=join_condition,
            relation_a=str(relation_a),
            relation_b=str(relation_b),
        )

        return sql

    def update_column_sql(
        self,
        dst_name: str,
        dst_column: str,
        clause: str,
        where_clause: Optional[str] = None,
    ) -> str:
        clause = f'alter table {dst_name} update {dst_column} = {clause}'
        if where_clause is not None:
            clause += f' where {where_clause}'
        return clause

    @available
    def get_csv_data(self, table):
        csv_funcs = [c.csvify for c in table._column_types]

        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")

        for row in table.rows:
            writer.writerow(tuple(csv_funcs[i](d) for i, d in enumerate(row)))

        return buf.getvalue()

    def run_sql_for_tests(self, sql, fetch, conn):
        client = conn.handle
        try:
            if fetch:
                result = client.query(sql).result_set
            else:
                result = client.command(sql)
            if fetch == "one" and len(result) > 0:
                return result[0]
            if fetch == "all":
                return result
        except BaseException as e:
            logger.error(sql)
            logger.error(e)
            raise
        finally:
            conn.state = 'close'

    def _build_settings_str(self, settings: Dict[str, Any]) -> str:
        res = []
        for key in settings:
            if isinstance(settings[key], str) and not settings[key].startswith("'"):
                res.append(f"{key}='{settings[key]}'")
            else:
                # Support old workaround https://github.com/ClickHouse/dbt-clickhouse/issues/240#issuecomment-1894692117
                res.append(f"{key}={settings[key]}")
        return '' if len(res) == 0 else 'SETTINGS ' + ', '.join(res) + '\n'

    @available
    def get_model_settings(self, model, engine='MergeTree'):
        settings = model['config'].get('settings', {})
        materialization_type = model['config'].get('materialized')
        conn = self.connections.get_if_exists()
        conn.handle.update_model_settings(settings, materialization_type)
        settings = self.filter_settings_by_engine(settings, engine)
        settings_str = self._build_settings_str(settings)
        return f"""
                    -- end_of_sql
                    {settings_str}
                    """

    @available
    def filter_settings_by_engine(self, settings, engine):
        filtered_settings = {}

        for key, value in settings.items():
            if 'MergeTree' not in engine and key in MERGETREE_EXCLUSIVE_SETTINGS:
                logger.warning(f"Setting {key} not available for engine {engine}, ignoring.")
            else:
                filtered_settings[key] = value

        return filtered_settings

    @available
    def get_model_query_settings(self, model):
        settings = model['config'].get('query_settings', {})
        settings_str = self._build_settings_str(settings)
        return (
            ''
            if settings_str == ''
            else f"""
            -- settings_section
            {settings_str}
            """
        )

    @available.parse_none
    def get_column_schema_from_query(
        self, sql: str, *args, query_settings: Optional[Dict[str, Any]] = None, **_
    ) -> List[ClickHouseColumn]:
        """Get a list of the Columns with names and data types from the given sql.

        query_settings: optional ClickHouse settings applied when introspecting the
        query schema so contract validation and schema-change detection match runtime
        query behavior (e.g. join_use_nulls). Accepts a dict positionally as the second
        argument for convenience from macros.
        """
        conn = self.connections.get_if_exists()
        if query_settings is None and args and isinstance(args[0], dict):
            query_settings = args[0]
        if query_settings:
            return conn.handle.columns_in_query(sql, settings=dict(query_settings))
        return conn.handle.columns_in_query(sql)

    @available.parse_none
    def normalize_data_types(self, data_types: List[Optional[str]]) -> List[Optional[str]]:
        """Return each type in the server's spelling, as reported by system.columns.

        Lets contracts accept equivalent spellings, e.g. backquoted Tuple element names.
        If a type is missing or rejected by the server, all types are returned unchanged
        so the contract check reports them.
        """
        types = [t for t in data_types if t]
        if not types or len(types) < len(data_types):
            return list(data_types)
        expressions = ', '.join(f"defaultValueOfTypeName('{escape_str(t)}')" for t in types)
        try:
            columns = self.get_column_schema_from_query(f'SELECT {expressions}')
        except DbtDatabaseError:
            return list(data_types)
        return [column.data_type for column in columns]

    @available.parse_none
    def format_columns(self, columns) -> List[Dict]:
        return [{'name': column.name, 'data_type': column.data_type} for column in columns]

    @available
    def get_credentials(self, connection_overrides) -> Dict:
        conn = self.connections.get_if_exists()
        if conn is None or conn.credentials is None:
            return dict()
        credentials = {
            'user': conn.credentials.user,
            'password': conn.credentials.password,
            'database': conn.credentials.database,
            'host': conn.credentials.host,
            'port': conn.credentials.port,
        }
        credentials.update(connection_overrides)

        for key in connection_overrides.keys():
            if not credentials[key]:
                credentials.pop(key)

        return credentials

    @classmethod
    def render_raw_columns_constraints(cls, raw_columns: Dict[str, Dict[str, Any]]) -> List:
        rendered_columns = []
        for v in raw_columns.values():
            default = (
                f"DEFAULT {v.get('default')}"
                if v.get('default') is not None and str(v.get('default')).strip()
                else ""
            )
            codec = f"CODEC({_codec})" if (_codec := v.get('codec')) else ""
            ttl = f"TTL {ttl}" if (ttl := v.get('ttl')) else ""
            # DEFAULT, CODEC and TTL are optional clauses. The adapter should support scenarios
            # where any of them are omitted. If specified together, they appear in
            # matching ClickHouse's canonical column modifier order: default->codec->ttl.
            clauses = " ".join(filter(None, [default, codec, ttl]))
            rendered_columns.append(
                f"{quote_identifier(v['name'])} {v['data_type']} {clauses}".rstrip()
            )
            if v.get("constraints"):
                warn_or_error(ConstraintNotSupported(constraint='column', adapter='clickhouse'))
        return rendered_columns

    @classmethod
    def render_model_constraint(cls, constraint: ModelLevelConstraint) -> Optional[str]:
        if constraint.type == ConstraintType.check and constraint.expression:
            if not constraint.name:
                raise DbtRuntimeError("CHECK Constraint 'name' is required")
            return f"CONSTRAINT {constraint.name} CHECK ({constraint.expression})"
        return None


@dataclass
class ClickHouseDatabase:
    name: str
    engine: str
    comment: str


def _expect_row_value(key: str, row: "agate.Row"):
    if key not in row.keys():
        raise DbtInternalError(f"Got a row without '{key}' column, columns: {row.keys()}")

    return row[key]


def _catalog_filter_schemas(
    used_schemas: FrozenSet[Tuple[str, str]],
) -> Callable[["agate.Row"], bool]:
    """Return a function that takes a row and decides if the row should be
    included in the catalog output.
    """
    schemas = frozenset((d.lower(), s.lower()) for d, s in used_schemas)

    def test(row: "agate.Row") -> bool:
        table_database = _expect_row_value('table_database', row)
        table_schema = _expect_row_value('table_schema', row)
        if table_schema is None:
            return False
        return (table_database, table_schema) in schemas

    return test


COLUMNS_EQUAL_SQL = '''
SELECT
    row_count_diff.difference as row_count_difference,
    diff_count.num_missing as num_mismatched
FROM (
    SELECT
        1 as id,
        (SELECT COUNT(*) as num_rows FROM {relation_a}) -
        (SELECT COUNT(*) as num_rows FROM {relation_b}) as difference
    ) as row_count_diff
INNER JOIN (
    SELECT
        1 as id,
        COUNT(*) as num_missing FROM (
            SELECT
                {columns_a}
            FROM {relation_a} as {alias_a}
            LEFT OUTER JOIN {relation_b} as {alias_b}
                ON {join_condition}
            WHERE {alias_b}.{first_column} IS NULL
            UNION ALL
            SELECT
                {columns_b}
            FROM {relation_b} as {alias_b}
            LEFT OUTER JOIN {relation_a} as {alias_a}
                ON {join_condition}
            WHERE {alias_a}.{first_column} IS NULL
        ) as missing
    ) as diff_count ON row_count_diff.id = diff_count.id
'''.strip()
