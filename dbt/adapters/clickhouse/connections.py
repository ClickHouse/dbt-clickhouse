import re
import time
import uuid
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Optional, Tuple, Union

from dbt.adapters.clickhouse.dbclient import ChRetryableException, get_db_client
from dbt.adapters.clickhouse.logger import logger
from dbt.adapters.clickhouse.usage_stats import UsageStatsReporter
from dbt.adapters.contracts.connection import AdapterResponse, Connection
from dbt.adapters.events.types import SQLQuery, SQLQueryStatus
from dbt.adapters.sql import SQLConnectionManager
from dbt_common.events.contextvars import get_node_info
from dbt_common.events.functions import fire_event
from dbt_common.exceptions import DbtRuntimeError
from dbt_common.utils import cast_to_str

if TYPE_CHECKING:
    import agate

retryable_exceptions = [ChRetryableException]
ddl_re = re.compile(r'^\s*(CREATE|DROP|ALTER)\s', re.IGNORECASE)


class ClickHouseConnectionManager(SQLConnectionManager):
    """
    ClickHouse Connector connection manager.
    """

    TYPE = 'clickhouse'

    def __init__(self, profile, mp_context) -> None:
        super().__init__(profile, mp_context)
        self.usage_stats = UsageStatsReporter(profile)

    @contextmanager
    def exception_handler(self, sql):
        try:
            yield
        except Exception as exp:
            logger.debug('Error running SQL: {}', sql)
            if isinstance(exp, DbtRuntimeError):
                raise
            raise DbtRuntimeError('ClickHouse exception:  ' + str(exp)) from exp

    @classmethod
    def open(cls, connection):
        if connection.state == 'open':
            logger.debug('Connection is already open, skipping open.')
            return connection
        credentials = cls.get_credentials(connection.credentials)

        def connect():
            return get_db_client(credentials)

        return cls.retry_connection(
            connection,
            connect=connect,
            logger=logger,
            retry_limit=credentials.retries,
            retryable_exceptions=retryable_exceptions,
        )

    def cancel(self, connection):
        connection_name = connection.name
        logger.debug('Cancelling query \'{}\'', connection_name)
        connection.handle.close()
        logger.debug('Cancel query \'{}\'', connection_name)

    def cleanup_all(self) -> None:
        super().cleanup_all()
        self.usage_stats.flush()

    def release(self):
        # Default: keep the connection open (historical behavior). With
        # `reuse_connections: false`, fall through to the base release()
        # which closes the handle so the next model picks a fresh replica.
        if self.profile.credentials.reuse_connections:
            return
        super().release()

    @classmethod
    def get_table_from_response(cls, response, column_names) -> "agate.Table":
        """
        Build agate table from response.
        :param response: ClickHouse query result
        :param column_names: Table column names
        """
        from dbt_common.clients.agate_helper import empty_table, table_from_data_flat

        # clickhouse-connect returns DDL/DCL responses (e.g. GRANT ... ON CLUSTER) with no
        # column metadata; there is no table to build from them.
        if not column_names:
            return empty_table()

        data = []
        for row in response:
            data.append(dict(zip(column_names, row, strict=True)))

        return table_from_data_flat(data, column_names)

    def execute(
        self, sql: str, auto_begin: bool = False, fetch: bool = False, limit: Optional[int] = None
    ) -> Tuple[AdapterResponse, "agate.Table"]:
        # Don't try to fetch result of clustered DDL responses, we don't know what to do with them
        if fetch and ddl_re.match(sql):
            fetch = False

        _, response, table = self._run_statement(sql, fetch)
        return response, table

    def add_query(
        self,
        sql: str,
        auto_begin: bool = True,
        bindings: Optional[Any] = None,
        abridge_sql_log: bool = False,
    ) -> Tuple[Connection, Any]:
        conn, _, _ = self._run_statement(sql, fetch=False, abridge_sql_log=abridge_sql_log)
        return conn, None

    def _run_statement(
        self, sql: str, fetch: bool, abridge_sql_log: bool = False
    ) -> Tuple[Connection, AdapterResponse, "agate.Table"]:
        sql = self._add_query_comment(sql)
        conn = self.get_thread_connection()
        client = conn.handle
        # On which situations the usage is sent:
        # - Every dbt command that runs a statement reports from here: run, build, test...
        # - Parse, list, deps and clean never reach ClickHouse, and debug carries no dbt flags, so they report nothing.
        # - Known limitation: get_column_schema_from_query queries through the client directly,
        #     so an invocation that runs nothing else is missed. That would be fix once
        #     get_column_schema_from_query go through _run_statement like any other query.
        self.usage_stats.report(client)

        query_id = str(uuid.uuid4())
        with self.exception_handler(sql):
            log_sql = f'{sql[:512]}...' if abridge_sql_log else sql
            fire_event(
                SQLQuery(conn_name=cast_to_str(conn.name), sql=log_sql, node_info=get_node_info())
            )
            pre = time.perf_counter()
            if fetch:
                query_result = client.query(sql, query_id=query_id)
            else:
                client.command(sql, query_id=query_id)
            status = self.get_status(client)
            fire_event(
                SQLQueryStatus(
                    status=status,
                    elapsed=time.perf_counter() - pre,
                    node_info=get_node_info(),
                    query_id=query_id,
                )
            )
            if fetch:
                table = self.get_table_from_response(
                    query_result.result_set, query_result.column_names
                )
            else:
                from dbt_common.clients.agate_helper import empty_table

                table = empty_table()
            return conn, AdapterResponse(_message=status, query_id=query_id), table

    @classmethod
    def get_credentials(cls, credentials):
        """
        Returns ClickHouse credentials
        """
        return credentials

    @classmethod
    def get_status(cls, _):
        """
        Returns connection status
        """
        return 'OK'

    @classmethod
    def get_response(cls, _):
        return 'OK'

    def begin(self):
        pass

    def commit(self):
        pass

    @classmethod
    def data_type_code_to_name(cls, type_code: Union[int, str]) -> str:
        assert isinstance(type_code, int)
        return ''
