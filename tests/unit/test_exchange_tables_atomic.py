import pytest

from tests.unit.macro_harness import SandboxSafeMock

SYNC = 'SYSTEM SYNC REPLICA ON CLUSTER "test_shard" db.live LIGHTWEIGHT'


def _relation(identifier):
    relation = SandboxSafeMock(schema='db', identifier=identifier, should_on_cluster=True)
    relation.__str__.return_value = f'`db`.`{identifier}`'
    return relation


def _run_exchange(macros, engine, cluster):
    statements = []

    def statement(name, *args, caller=None, **kwargs):
        statements.append(' '.join(caller().split()))
        return ''

    adapter = SandboxSafeMock()
    adapter.get_clickhouse_cluster_name.return_value = cluster
    config = SandboxSafeMock()
    config.get.return_value = engine
    macros.call(
        'exchange_tables_atomic',
        _relation('live__dbt_backup'),
        _relation('live'),
        context={'adapter': adapter, 'config': config, 'statement': statement},
    )
    return statements


def test_replicated_exchange_does_not_wait_for_merges(macros):
    statements = _run_exchange(macros, 'ReplicatedMergeTree()', '"test_shard"')

    assert len(statements) == 2
    assert statements[0] == SYNC
    assert statements[1].startswith('EXCHANGE TABLES `db`.`live__dbt_backup` AND `db`.`live`')


@pytest.mark.parametrize(
    'engine,cluster',
    [('MergeTree()', '"test_shard"'), ('ReplicatedMergeTree()', None)],
)
def test_exchange_without_sync(macros, engine, cluster):
    statements = _run_exchange(macros, engine, cluster)

    assert len(statements) == 1
    assert statements[0].startswith('EXCHANGE TABLES')
