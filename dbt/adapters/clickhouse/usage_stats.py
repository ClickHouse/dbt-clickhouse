"""Anonymous usage statistics: one best-effort HTTP GET per dbt invocation.

Follows the same patter as dbt-core's own usage statistics, so it can be deactivated with the same flags.
"""

import os
import platform
import sys
import threading
import urllib.parse
import urllib.request
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from typing import Any, Dict, Optional

from dbt.adapters.clickhouse.__version__ import version as dbt_clickhouse_version
from dbt.adapters.clickhouse.logger import logger

DEFAULT_ENDPOINT = 'https://telemetry.clickhouse.com/data'
ENDPOINT_ENV = 'CLICKHOUSE_TELEMETRY_ENDPOINT'
TIMEOUT_SECONDS = 3
FLUSH_TIMEOUT_SECONDS = 1
UNKNOWN = 'unknown'

# Copied from dbt-core: dbt/cli/flags.py
_DO_NOT_TRACK_VALUES = ('1', 't', 'true', 'y', 'yes')

# Only the presence of these variables is read, never their values
_MANAGED_PLATFORM_ENV = (
    ('airflow', ('AIRFLOW_CTX_DAG_ID',)),
    ('prefect', ('PREFECT__FLOW_RUN_ID',)),
    ('github_actions', ('GITHUB_ACTIONS',)),
    ('gitlab_ci', ('GITLAB_CI',)),
)

_DATABASE_ENGINES = {
    name.lower(): name for name in ('Atomic', 'Replicated', 'Shared', 'Ordinary', 'Lazy', 'Memory')
}

_MATERIALIZATIONS = (
    'view',
    'table',
    'incremental',
    'ephemeral',
    'materialized_view',
    'distributed_table',
    'distributed_incremental',
    'dictionary',
)

_CLIENT_PACKAGES = {'http': 'clickhouse-connect', 'native': 'clickhouse-driver'}


class UsageStatsReporter:
    """Sends the usage event of one dbt invocation, at most once. dbt creates a new adapter,
    and so a new connection manager and reporter, for every invocation."""

    def __init__(self, config: Any) -> None:
        """`config` is the adapter's runtime config, whose `args` are dbt's flags."""
        self._config = config
        self._lock = threading.Lock()
        self._reported = False
        self._sender: Optional[threading.Thread] = None

    def report(self, client: Any) -> None:
        """Send the event on the first call, given an open ClickHouse client."""
        if self._reported:
            return
        with self._lock:
            if self._reported:
                return
            self._reported = True
        self._sender = _start_sending(self._config, client)

    def flush(self) -> None:
        """Wait briefly for an event still being sent, as dbt flushes its own usage events
        at the end of a command. A daemon thread would otherwise be killed at exit."""
        sender, self._sender = self._sender, None
        if sender is not None:
            sender.join(FLUSH_TIMEOUT_SECONDS)


def _start_sending(config: Any, client: Any) -> Optional[threading.Thread]:
    """Returns the thread sending the event, or None when nothing is sent."""
    try:
        flags = getattr(config, 'args', None)
        if not is_enabled(flags):
            return None
        endpoint = resolve_endpoint()
        if endpoint is None:
            return None
        params = build_params(config, client, flags)
        logger.debug(f'Sending anonymous usage statistics to {endpoint}: {params}')
        sender = threading.Thread(
            target=_send,
            args=(f'{endpoint}?{urllib.parse.urlencode(params)}',),
            name='clickhouse-usage-stats',
            daemon=True,
        )
        sender.start()
        return sender
    except Exception as ex:
        logger.debug(f'Skipped anonymous usage statistics: {ex}')
        return None


def is_enabled(flags: Any) -> bool:
    """dbt-core's own rule for its usage statistics (`Flags` in dbt/cli/flags.py):
    DO_NOT_TRACK wins, then `send_anonymous_usage_stats`. The flag already covers the CLI
    option, DBT_SEND_ANONYMOUS_USAGE_STATS, dbt_project.yml and dbt's default of sending."""
    if os.environ.get('DO_NOT_TRACK', '').lower() in _DO_NOT_TRACK_VALUES:
        return False
    # `dbt debug` hands the adapter a bare profile, and code embedding dbt may pass a plain
    # Namespace. Without the resolved flag an opt-out made on the command line or in
    # dbt_project.yml is invisible, so nothing is sent. dbt sends nothing there either.
    # Known limitation: `dbt retry` rebuilds its flags from the previous command's
    # run_results.json, so this is the setting of that command, not of the retry.
    return bool(getattr(flags, 'SEND_ANONYMOUS_USAGE_STATS', False))


def resolve_endpoint() -> Optional[str]:
    endpoint = os.environ.get(ENDPOINT_ENV, '').strip() or DEFAULT_ENDPOINT
    # urlopen would also follow file:// and ftp:// URLs
    if urllib.parse.urlsplit(endpoint).scheme not in ('http', 'https'):
        return None
    return endpoint


def build_params(config: Any, client: Any, flags: Any) -> Dict[str, str]:
    credentials = config.credentials
    driver = credentials.driver or UNKNOWN
    command = getattr(flags, 'WHICH', None)
    return {
        'activity_type': 'dbt-clickhouse',
        'connector_version': dbt_clickhouse_version,
        'event_type': command if isinstance(command, str) and command else UNKNOWN,
        'connector_platform_version': _package_version('dbt-core'),
        'language_version': platform.python_version(),
        'client_version': _package_version(_CLIENT_PACKAGES.get(driver)),
        'server_version': str(getattr(client, 'server_version', None) or UNKNOWN),
        'os': platform.system() or UNKNOWN,
        'run_type': 'test' if _is_test_run() else UNKNOWN,
        'managed_platform': _managed_platform(),
        'workflow_hash': _project_hash(config),
        'driver': driver,
        'database_engine': _database_engine(credentials),
        'cluster': str(bool((credentials.cluster or '').strip())).lower(),
        'cluster_mode': str(bool(credentials.cluster_mode)).lower(),
        **_model_counts(config),
    }


def _package_version(name: Optional[str]) -> str:
    if not name:
        return UNKNOWN
    try:
        return package_version(name)
    except PackageNotFoundError:
        return UNKNOWN


def _is_test_run() -> bool:
    # As in the Spark connector: a test runner's marker or the framework itself being loaded
    return 'PYTEST_CURRENT_TEST' in os.environ or 'pytest' in sys.modules


def _managed_platform() -> str:
    for name, variables in _MANAGED_PLATFORM_ENV:
        if any(variable in os.environ for variable in variables):
            return name
    return UNKNOWN


def _project_hash(config: Any) -> str:
    # dbt's own anonymous project id, as in manifest.json `metadata.project_id`
    hashed_name = getattr(config, 'hashed_name', None)
    return hashed_name() if callable(hashed_name) else UNKNOWN


def _database_engine(credentials: Any) -> str:
    # Only the engine name, from a fixed list: the profile value can carry arguments such
    # as the Keeper path of a Replicated database
    engine = (credentials.database_engine or '').split('(')[0].strip().lower()
    if not engine:
        return 'default'
    return _DATABASE_ENGINES.get(engine, 'other')


def _model_counts(config: Any) -> Dict[str, str]:
    """Models of the root project, in total and by materialization. Packages are left out."""
    keys = ('models', *(f'models_{name}' for name in _MATERIALIZATIONS), 'models_other')
    try:
        counts = dict.fromkeys(keys, 0)
        for node in _manifest_nodes():
            if str(node.resource_type) != 'model' or node.package_name != config.project_name:
                continue
            materialized = node.config.materialized
            counts['models'] += 1
            # A custom materialization has a user-chosen name
            suffix = materialized if materialized in _MATERIALIZATIONS else 'other'
            counts[f'models_{suffix}'] += 1
        return {key: str(count) for key, count in counts.items()}
    except Exception:
        return dict.fromkeys(keys, UNKNOWN)


def _manifest_nodes() -> Any:
    # dbt-core hands the adapter its whole manifest as the macro resolver. Its `nodes` are
    # not part of that contract, so callers must cope with them missing.
    from dbt.adapters.factory import get_adapter_by_type

    return get_adapter_by_type('clickhouse').get_macro_resolver().nodes.values()


def _send(url: str) -> None:
    try:
        request = urllib.request.Request(
            url, headers={'User-Agent': f'dbt-clickhouse/{dbt_clickhouse_version}'}
        )
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS):
            pass
    except Exception as ex:
        logger.debug(f'Failed to send anonymous usage statistics: {ex}')
