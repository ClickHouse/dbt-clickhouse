from unittest.mock import MagicMock, patch

import pytest
from dbt.adapters.clickhouse.credentials import ClickHouseCredentials
from dbt.adapters.clickhouse.httpclient import ChHttpClient
from dbt.adapters.clickhouse.nativeclient import ChNativeClient
from dbt_common.exceptions import DbtRuntimeError


def _credentials(**kwargs):
    return ClickHouseCredentials(
        host='localhost',
        port=9000,
        user='default',
        password='',
        schema='default',
        **kwargs,
    )


@pytest.mark.parametrize('database', [None, '', 'analytics'])
def test_profile_normalizes_database(database):
    credentials = ClickHouseCredentials.from_dict({'schema': 'analytics', 'database': database})

    assert credentials.database == ''
    assert credentials.schema == 'analytics'


def test_profile_rejects_different_database():
    with pytest.raises(DbtRuntimeError, match='database must be omitted or have the same value'):
        ClickHouseCredentials.from_dict({'schema': 'analytics', 'database': 'logical_database'})


@pytest.mark.parametrize('tcp_keepalive', [False, True, [60, 30, 3]])
def test_tcp_keepalive_validates(tcp_keepalive):
    credentials = _credentials(tcp_keepalive=tcp_keepalive)

    ClickHouseCredentials.validate(credentials.to_dict(omit_none=True))

    assert credentials.tcp_keepalive == tcp_keepalive


@pytest.mark.parametrize(
    'tcp_keepalive,expected',
    [(False, False), (True, True), ([60, 30, 3], (60, 30, 3))],
)
def test_tcp_keepalive_passed_to_driver(tcp_keepalive, expected):
    client = ChNativeClient.__new__(ChNativeClient)
    client._conn_settings = {}

    with patch('clickhouse_driver.Client', MagicMock()) as mock_client:
        client._create_client(_credentials(tcp_keepalive=tcp_keepalive))

    assert mock_client.call_args.kwargs['tcp_keepalive'] == expected


@pytest.mark.parametrize('ca_cert', [None, '/certs/ca.pem'])
@pytest.mark.parametrize(
    'client_class,driver_factory,driver_kwarg',
    [
        (ChHttpClient, 'clickhouse_connect.get_client', 'ca_cert'),
        (ChNativeClient, 'clickhouse_driver.Client', 'ca_certs'),
    ],
)
def test_ca_cert_passed_to_driver(client_class, driver_factory, driver_kwarg, ca_cert):
    client = client_class.__new__(client_class)
    client._conn_settings = {}

    with patch(driver_factory, MagicMock()) as mock_factory:
        client._create_client(_credentials(secure=True, ca_cert=ca_cert))

    assert mock_factory.call_args.kwargs[driver_kwarg] == ca_cert
