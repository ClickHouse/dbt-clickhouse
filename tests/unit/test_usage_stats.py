import threading
from argparse import Namespace
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import parse_qs, parse_qsl, urlsplit

import dbt.flags
import pytest
from dbt.adapters.clickhouse import usage_stats
from dbt.adapters.clickhouse.__version__ import version as dbt_clickhouse_version
from dbt.adapters.clickhouse.connections import ClickHouseConnectionManager
from dbt.adapters.clickhouse.credentials import ClickHouseCredentials
from dbt.mp_context import get_mp_context

SECRETS = {
    'host': 'secret-host.internal',
    'user': 'secret_user',
    'password': 'secret_password',
    'schema': 'secret_schema',
    'project_name': 'secret_project',
}


def _config(send_flag=True, **credentials):
    credentials = {
        'host': SECRETS['host'],
        'user': SECRETS['user'],
        'password': SECRETS['password'],
        'schema': SECRETS['schema'],
        'driver': 'http',
        **credentials,
    }
    return SimpleNamespace(
        credentials=ClickHouseCredentials(**credentials),
        args=SimpleNamespace(SEND_ANONYMOUS_USAGE_STATS=send_flag, WHICH='run'),
        project_name=SECRETS['project_name'],
        hashed_name=lambda: 'd41d8cd98f00b204e9800998ecf8427e',
    )


def _client(server_version='26.3.1.1'):
    return SimpleNamespace(server_version=server_version)


@pytest.fixture
def sent(monkeypatch):
    """Capturing sink: the URLs that would have been requested, sent synchronously."""
    urls = []
    monkeypatch.delenv('DO_NOT_TRACK', raising=False)
    monkeypatch.delenv(usage_stats.ENDPOINT_ENV, raising=False)
    monkeypatch.setattr(usage_stats, '_send', urls.append)
    monkeypatch.setattr(
        usage_stats.threading,
        'Thread',
        lambda target, args, **_: SimpleNamespace(
            start=lambda: target(*args), join=lambda timeout=None: None
        ),
    )
    return urls


def _report(config, client):
    reporter = usage_stats.UsageStatsReporter(config)
    reporter.report(client)
    return reporter


def _manager(config):
    conn = MagicMock()
    conn.name = 'test'
    conn.handle.server_version = '26.3.1.1'
    manager = ClickHouseConnectionManager(config, get_mp_context())
    manager.get_thread_connection = MagicMock(return_value=conn)
    manager._add_query_comment = lambda sql: sql
    return manager


def _params(url):
    return dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))


class TestPayload:
    def test_params_sent(self, sent):
        _report(_config(), _client())

        assert len(sent) == 1
        assert sent[0].startswith(f'{usage_stats.DEFAULT_ENDPOINT}?')
        params = _params(sent[0])
        assert list(params) == [
            'activity_type',
            'connector_version',
            'dbt_command',
            'dbt_core_version',
            'python_version',
            'driver_version',
            'clickhouse_version',
            'os',
            'run_type',
            'orchestrator',
            'project_id',
            'driver',
            'clickhouse_cloud',
            'database_engine',
            'cluster_configured',
            'cluster_mode',
            'model_count',
        ]
        assert params['activity_type'] == 'dbt-clickhouse'
        assert params['connector_version'] == dbt_clickhouse_version
        assert params['dbt_command'] == 'run'
        assert params['clickhouse_version'] == '26.3.1.1'
        assert params['run_type'] == 'test'
        assert params['project_id'] == 'd41d8cd98f00b204e9800998ecf8427e'
        assert params['driver'] == 'http'
        assert params['clickhouse_cloud'] == 'false'
        assert usage_stats.UNKNOWN not in (
            params['dbt_core_version'],
            params['python_version'],
            params['driver_version'],
            params['os'],
        )

    def test_no_identifying_value_is_sent(self, sent):
        _report(_config(cluster='secret_cluster'), _client())

        for secret in (*SECRETS.values(), 'secret_cluster'):
            assert secret not in sent[0]

    def test_every_param_is_sent_when_nothing_is_known(self, sent, monkeypatch):
        monkeypatch.delitem(usage_stats.sys.modules, 'pytest')
        monkeypatch.delenv('PYTEST_CURRENT_TEST', raising=False)
        for _, variables in usage_stats._ORCHESTRATOR_ENV:
            for variable in variables:
                monkeypatch.delenv(variable, raising=False)
        flags = SimpleNamespace(SEND_ANONYMOUS_USAGE_STATS=True)
        config = SimpleNamespace(credentials=ClickHouseCredentials(), args=flags)

        _report(config, SimpleNamespace())

        params = _params(sent[0])
        for key in (
            'dbt_command',
            'driver_version',
            'clickhouse_version',
            'run_type',
            'orchestrator',
            'project_id',
            'driver',
        ):
            assert params[key] == usage_stats.UNKNOWN

    @pytest.mark.parametrize(
        'credentials,expected',
        [
            ({'host': 'abc123.eu-west-1.aws.clickhouse.cloud'}, 'true'),
            ({'database_engine': 'Shared'}, 'true'),
            ({'host': 'clickhouse.cloud.example.com'}, 'false'),
        ],
    )
    def test_clickhouse_cloud(self, sent, credentials, expected):
        _report(_config(**credentials), _client())

        assert _params(sent[0])['clickhouse_cloud'] == expected

    @pytest.mark.parametrize(
        'database_engine,expected',
        [
            (None, 'default'),
            ('', 'default'),
            ('Atomic', 'Atomic'),
            ('shared', 'Shared'),
            ("Replicated('/clickhouse/secret_path', '{shard}', '{replica}')", 'Replicated'),
            ('SecretEngine', 'other'),
        ],
    )
    def test_database_engine_is_a_name_from_a_fixed_list(self, sent, database_engine, expected):
        _report(_config(database_engine=database_engine), _client())

        assert _params(sent[0])['database_engine'] == expected
        assert 'secret' not in sent[0].lower()

    @pytest.mark.parametrize(
        'credentials,cluster,cluster_mode',
        [
            ({}, 'false', 'false'),
            ({'cluster': ' '}, 'false', 'false'),
            ({'cluster': 'secret_cluster'}, 'true', 'false'),
            ({'cluster_mode': True}, 'false', 'true'),
        ],
    )
    def test_cluster_usage_is_reported_without_its_name(
        self, sent, credentials, cluster, cluster_mode
    ):
        _report(_config(**credentials), _client())

        params = _params(sent[0])
        assert (params['cluster_configured'], params['cluster_mode']) == (cluster, cluster_mode)
        assert 'secret_cluster' not in sent[0]

    def test_run_type_is_test_with_only_the_pytest_marker_variable(self, sent, monkeypatch):
        monkeypatch.delitem(usage_stats.sys.modules, 'pytest')
        monkeypatch.setenv('PYTEST_CURRENT_TEST', '')

        _report(_config(), _client())

        assert _params(sent[0])['run_type'] == 'test'

    def test_orchestrator_from_environment(self, sent, monkeypatch):
        monkeypatch.setenv('AIRFLOW_CTX_DAG_ID', 'secret_dag')

        _report(_config(), _client())

        assert _params(sent[0])['orchestrator'] == 'airflow'
        assert 'secret_dag' not in sent[0]

    def test_native_driver_reports_clickhouse_driver_version(self, sent):
        from importlib.metadata import version

        _report(_config(driver='native'), _client())

        assert _params(sent[0])['driver_version'] == version('clickhouse-driver')

    def test_models_of_the_root_project_are_counted(self, sent, monkeypatch):
        def node(resource_type='model', package_name=SECRETS['project_name']):
            return SimpleNamespace(
                name='secret_model', resource_type=resource_type, package_name=package_name
            )

        nodes = [node(), node(), node(package_name='some_package'), node('seed'), node('test')]
        adapter = MagicMock()
        adapter.get_macro_resolver.return_value.nodes = dict(enumerate(nodes))
        monkeypatch.setattr('dbt.adapters.factory.get_adapter_by_type', lambda _: adapter)

        _report(_config(), _client())

        assert _params(sent[0])['model_count'] == '2'
        assert 'secret' not in sent[0].lower()

    def test_model_count_is_unknown_without_a_manifest(self, sent, monkeypatch):
        monkeypatch.setattr(
            'dbt.adapters.factory.get_adapter_by_type', MagicMock(side_effect=KeyError)
        )

        _report(_config(), _client())

        assert _params(sent[0])['model_count'] == usage_stats.UNKNOWN
        assert _params(sent[0])['dbt_command'] == 'run'


class TestOncePerInvocation:
    def test_a_reporter_sends_once(self, sent):
        reporter = usage_stats.UsageStatsReporter(_config())

        for _ in range(3):
            reporter.report(_client())

        assert len(sent) == 1

    def test_opted_out_invocation_is_not_evaluated_again(self, sent, monkeypatch):
        is_enabled = MagicMock(return_value=False)
        monkeypatch.setattr(usage_stats, 'is_enabled', is_enabled)
        reporter = usage_stats.UsageStatsReporter(_config())

        reporter.report(_client())
        reporter.report(_client())

        assert sent == []
        assert is_enabled.call_count == 1

    def test_flush_waits_briefly_for_the_event_being_sent(self, sent):
        reporter = _report(_config(), _client())
        sender = reporter._sender = MagicMock()

        reporter.flush()
        reporter.flush()

        sender.join.assert_called_once_with(usage_stats.FLUSH_TIMEOUT_SECONDS)

    def test_flush_without_an_event_does_not_wait(self, sent):
        reporter = _report(_config(send_flag=False), _client())

        reporter.flush()

        assert reporter._sender is None

    def test_statements_of_a_connection_manager_report_once(self, sent):
        manager = _manager(_config())

        manager.execute('SELECT 1')
        manager.execute('SELECT 2')

        assert len(sent) == 1
        assert _params(sent[0])['clickhouse_version'] == '26.3.1.1'

    def test_each_connection_manager_reports(self, sent):
        # dbt builds a new adapter and connection manager for every invocation
        _manager(_config()).execute('SELECT 1')
        _manager(_config()).execute('SELECT 1')

        assert len(sent) == 2

    def test_connection_cleanup_flushes(self, sent):
        manager = _manager(_config())
        manager.usage_stats = MagicMock()

        manager.cleanup_all()

        manager.usage_stats.flush.assert_called_once_with()


class TestOptOut:
    def test_dbt_flag(self, sent):
        _report(_config(send_flag=False), _client())

        assert sent == []

    def test_nothing_is_sent_when_args_do_not_carry_the_dbt_flag(self, sent):
        # Code embedding dbt can build the config from a plain Namespace
        config = _config()
        config.args = Namespace(profile=None, target=None)

        _report(config, _client())

        assert sent == []

    def test_nothing_is_sent_without_dbt_flags(self, sent):
        # `dbt debug` hands the adapter a profile with no `args`
        config = _config()
        del config.args

        _report(config, _client())

        assert sent == []

    @pytest.mark.parametrize('value', ['1', 't', 'true', 'TRUE', 'y', 'yes'])
    def test_do_not_track(self, sent, monkeypatch, value):
        monkeypatch.setenv('DO_NOT_TRACK', value)

        _report(_config(), _client())

        assert sent == []

    @pytest.mark.parametrize('value', ['0', 'false', ''])
    def test_do_not_track_off_keeps_reporting(self, sent, monkeypatch, value):
        monkeypatch.setenv('DO_NOT_TRACK', value)

        _report(_config(), _client())

        assert len(sent) == 1

    @pytest.mark.parametrize('value,expected', [('1', False), ('yes', False), ('0', True)])
    def test_do_not_track_matches_dbt_core(self, monkeypatch, value, expected):
        # Guards the copied rule: dbt-core's real flags must agree with ours
        monkeypatch.setenv('DO_NOT_TRACK', value)
        monkeypatch.delenv('DBT_SEND_ANONYMOUS_USAGE_STATS', raising=False)
        monkeypatch.setattr(dbt.flags, 'GLOBAL_FLAGS', None)
        dbt.flags.set_from_args(Namespace(), None)

        assert dbt.flags.get_flags().SEND_ANONYMOUS_USAGE_STATS is expected
        assert usage_stats.is_enabled(dbt.flags.get_flags()) is expected


class TestEndpoint:
    def test_override(self, sent, monkeypatch):
        monkeypatch.setenv(usage_stats.ENDPOINT_ENV, 'http://localhost:1/capture')

        _report(_config(), _client())

        assert sent[0].startswith('http://localhost:1/capture?')

    def test_override_preserves_query_and_telemetry_fields(self, sent, monkeypatch):
        _report(_config(), _client())
        expected = parse_qs(urlsplit(sent[0]).query, keep_blank_values=True)
        monkeypatch.setenv(
            usage_stats.ENDPOINT_ENV,
            'https://example.com/data?tenant=a%26b&tag=one&tag=two&empty=&activity_type=old#part',
        )

        _report(_config(), _client())

        url = urlsplit(sent[1])
        assert url.fragment == ''
        assert parse_qs(url.query, keep_blank_values=True) == {
            **expected,
            'tenant': ['a&b'],
            'tag': ['one', 'two'],
            'empty': [''],
        }

    def test_override_is_not_logged(self, sent, monkeypatch):
        debug = MagicMock()
        monkeypatch.setattr(usage_stats.logger, 'debug', debug)
        monkeypatch.setenv(usage_stats.ENDPOINT_ENV, 'https://example.com/data?token=secret_token')

        _report(_config(), _client())

        assert _params(sent[0])['token'] == 'secret_token'
        assert 'secret_token' not in str(debug.call_args_list)

    def test_non_http_override_sends_nothing(self, sent, monkeypatch):
        monkeypatch.setenv(usage_stats.ENDPOINT_ENV, 'file:///etc/passwd')

        _report(_config(), _client())

        assert sent == []


class TestFailuresNeverRaise:
    def test_request_error_does_not_log_endpoint(self, monkeypatch):
        url = 'http://127.0.0.1:1/data?token=secret_token'
        debug = MagicMock()
        monkeypatch.setattr(usage_stats.logger, 'debug', debug)
        monkeypatch.setattr(
            usage_stats.urllib.request, 'urlopen', MagicMock(side_effect=OSError(url))
        )

        usage_stats._send(url)

        assert 'secret_token' not in str(debug.call_args_list)

    def test_building_the_event_fails(self, sent, monkeypatch):
        monkeypatch.setattr(usage_stats, 'build_params', MagicMock(side_effect=RuntimeError))

        _report(_config(), _client())

        assert sent == []

    def test_unreachable_endpoint(self):
        usage_stats._send('http://127.0.0.1:1/data?activity_type=dbt-clickhouse')

    def test_endpoint_error_status(self, http_server):
        http_server.status = 500

        usage_stats._send(f'{http_server.url}?activity_type=dbt-clickhouse')

        assert len(http_server.requests) == 1


@pytest.fixture
def http_server():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            server.requests.append((self.path, dict(self.headers)))
            self.send_response(server.status)
            self.end_headers()

        def log_message(self, *_):
            pass

    server = HTTPServer(('127.0.0.1', 0), Handler)
    server.status = 200
    server.requests = []
    server.url = f'http://127.0.0.1:{server.server_port}/data'
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


def test_event_reaches_the_endpoint_from_a_daemon_thread(http_server, monkeypatch):
    monkeypatch.delenv('DO_NOT_TRACK', raising=False)
    monkeypatch.setenv(usage_stats.ENDPOINT_ENV, f'{http_server.url}?tenant=example#part')

    sender = _report(_config(), _client())._sender

    assert sender.name == 'clickhouse-usage-stats'
    assert sender.daemon
    sender.join(timeout=5)
    path, headers = http_server.requests[0]
    assert _params(path)['tenant'] == 'example'
    assert _params(path)['activity_type'] == 'dbt-clickhouse'
    assert headers['User-Agent'] == f'dbt-clickhouse/{dbt_clickhouse_version}'
