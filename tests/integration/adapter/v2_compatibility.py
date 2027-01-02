"""Everything the integration suite shares to run against dbt v2 as well as dbt Core 1.x.

Fixture migration: dbt v2 (the Rust engine, dbt-labs/dbt) turns several dbt 1.10
deprecations into parse errors. The helpers in the first part rewrite inherited fixtures
into the forms both engines accept, so the same tests run on either one.

Subprocess shim: when DBT_CH_TEST_V2_BINARY is set to the path of a dbt v2
binary (e.g. ../dbt/target/debug/dbt), `dbt.tests.util.run_dbt` is replaced with
a subprocess wrapper that shells out to that binary instead of invoking the
Python dbtRunner in-process. Everything else in the test framework (project
scaffolding, schema setup, `project.run_sql` assertions) still runs through the
Python adapter, so tests exercise the dbt v2 engine for dbt commands while
keeping their Python-side assertions.

The subprocess relies on two invariants of dbt's own `project` fixture
(dbt.tests.fixtures.project): the test chdirs into the generated project root,
and DBT_PROFILES_DIR points at the generated profiles.yml.

Results are re-hydrated from target/run_results.json into DbtV2RunResult
objects (.status / .message / .unique_id, plus a lazy .node hydrated from
target/manifest.json into dbt's real Python node classes). get_manifest() is
patched to hydrate dbt v2's manifest.json the same way (v2 never writes
partial_parse.msgpack). Out of scope: dbt event callbacks (a test that passes
`callbacks=` fails on v2 until it asserts on artifacts or output, or is marked
skip_on_v2) and Python-format log capture (run_dbt_and_capture returns the binary's
stdout+stderr instead).
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
import yaml

_DBT_V2_BINARY = os.environ.get('DBT_CH_TEST_V2_BINARY', '')
if _DBT_V2_BINARY:
    # Resolved at import, while the checkout is still the working directory: the project
    # fixture chdirs into the generated project, where a relative path would stop resolving.
    _DBT_V2_BINARY = os.path.abspath(shutil.which(_DBT_V2_BINARY) or _DBT_V2_BINARY)


def is_dbt_v2():
    return bool(_DBT_V2_BINARY)


def skip_on_v2(reason):
    return pytest.mark.skipif(is_dbt_v2(), reason=reason)


# Types the engines infer for seed CSV columns: v2 picks the wide ones where Python's agate
# picks the narrow ones. The v2 values flip to the narrow types once
# https://github.com/ClickHouse/dbt-clickhouse/issues/812 is fixed.
SEED_INT_TYPE = 'Int64' if is_dbt_v2() else 'Int32'
SEED_FLOAT_TYPE = 'Float64' if is_dbt_v2() else 'Float32'
SEED_DATETIME_TYPE = 'DateTime64(6)' if is_dbt_v2() else 'DateTime'


# ---------------------------------------------------------------------------
# Migration of deprecated generic-test yml forms.
#
# Many test fixtures inherited from the dbt-tests-adapter package still use the
# deprecated schema.yml forms: custom test arguments directly under the test
# name, and config keys like `severity` at the test's top level. Python dbt
# only warns about these; dbt v2 fails the parse (dbt1159). Upstream has
# not migrated its fixtures yet (checked 2026-11-26, dbt-tests-adapter 1.20.0
# and dbt-adapters main), so we rewrite them ourselves. Both engines accept the
# modern `arguments:` / `config:` forms.
# ---------------------------------------------------------------------------

TEST_CONFIG_KEYS = {
    'severity',
    'tags',
    'where',
    'error_if',
    'warn_if',
    'fail_calc',
    'store_failures',
    'store_failures_as',
    'limit',
    'enabled',
    'alias',
    'database',
    'schema',
    'meta',
    'group',
}
TEST_RESERVED_KEYS = {'name', 'description', 'config', 'arguments', 'column_name'}


def _migrate_test_entry(entry):
    if not isinstance(entry, dict):
        return entry, False
    out, changed = {}, False
    for test_name, body in entry.items():
        if not isinstance(body, dict):
            out[test_name] = body
            continue
        new_body, args, cfg = {}, {}, {}
        for key, value in body.items():
            if key in TEST_RESERVED_KEYS:
                new_body[key] = value
            elif key in TEST_CONFIG_KEYS:
                cfg[key] = value
            else:
                args[key] = value
        if args:
            new_body.setdefault('arguments', {}).update(args)
            changed = True
        if cfg:
            new_body.setdefault('config', {}).update(cfg)
            changed = True
        out[test_name] = new_body
    return out, changed


# dbt 1.10 deprecations (hard errors in dbt v2): node-level `docs`,
# `meta` and `tags` belong under `config:`.
_CONFIG_KEYS = ('docs', 'meta', 'tags')


def _migrate_config_keys(node):
    changed = False
    for key in _CONFIG_KEYS:
        if key in node:
            node.setdefault('config', {})[key] = node.pop(key)
            changed = True
    return changed


def _migrate_node(node):
    changed = _migrate_config_keys(node)
    if isinstance(node.get('data_tests'), list):
        new_list = []
        for entry in node['data_tests']:
            new_entry, entry_changed = _migrate_test_entry(entry)
            new_list.append(new_entry)
            changed = changed or entry_changed
        node['data_tests'] = new_list
    for col in node.get('columns') or []:
        changed = _migrate_node(col) or changed
    return changed


def migrate_yml(yml_str):
    """Rewrite deprecated yml (top-level generic-test args, node-level
    docs/meta/tags) into the modern `arguments:` / `config:` form. No-op if
    nothing to migrate."""
    try:
        doc = yaml.safe_load(yml_str)
    except yaml.YAMLError:
        # Not every yml fixture is valid yml, e.g. the unit_testing types schema.yml is a
        # `str.format` template that the test fills in and rewrites itself.
        return yml_str
    if not isinstance(doc, dict):
        return yml_str
    changed = False
    for node in doc.get('models') or []:
        if isinstance(node, dict):
            changed = _migrate_node(node) or changed
    for node in doc.get('exposures') or []:
        if isinstance(node, dict):
            changed = _migrate_config_keys(node) or changed
    return yaml.safe_dump(doc) if changed else yml_str


def migrate_project_files(file_dict):
    """Apply `migrate_yml` to every yml file of a (possibly nested) fixture dict."""
    out = {}
    for name, value in file_dict.items():
        if name.endswith(('.yml', '.yaml')):
            out[name] = migrate_yml(value if isinstance(value, str) else yaml.safe_dump(value))
        elif isinstance(value, dict):
            out[name] = migrate_project_files(value)
        else:
            out[name] = value
    return out


# ---------------------------------------------------------------------------
# Migration of unprefixed configs in dbt_project.yml.
#
# dbt v2 only accepts resource configs in the `+key` form (unprefixed keys
# are dbt1013 "custom keys must go under +meta"); Python dbt accepts both.
# ---------------------------------------------------------------------------

_RESOURCE_SECTIONS = (
    'models',
    'seeds',
    'snapshots',
    'sources',
    'tests',
    'data_tests',
    'unit_tests',
)
# A dict value is a resource path unless its key is one of these dict-valued configs.
_DICT_CONFIGS = {
    'persist_docs',
    'meta',
    'column_types',
    'grants',
    'docs',
    'contract',
    'settings',
    'query_settings',
}


def _prefix_configs(section):
    out = {}
    for key, value in section.items():
        if key.startswith('+'):
            out[key] = value
        elif not isinstance(value, dict) or key in _DICT_CONFIGS:
            out[f'+{key}'] = value
        else:
            out[key] = _prefix_configs(value)
    return out


def migrate_project_config(project_config):
    """Add the `+` prefix to the resource configs of a dbt_project.yml dict."""
    return {
        key: _prefix_configs(value)
        if key in _RESOURCE_SECTIONS and isinstance(value, dict)
        else value
        for key, value in project_config.items()
    }


# ---------------------------------------------------------------------------
# Subprocess replacement for dbt.tests.util.run_dbt (see the module docstring).
# ---------------------------------------------------------------------------


class DbtV2Artifact:
    """Duck-typed attribute wrapper over a dict from a dbt v2 artifact."""

    def __init__(self, data):
        self._data = data
        self.__dict__.update(data)


class DbtV2Manifest:
    """Stand-in for dbt's Manifest, hydrated from dbt v2's manifest.json."""

    def __init__(self, nodes, sources):
        self.nodes = nodes
        self.sources = sources


class DbtV2RunResult(DbtV2Artifact):
    """Duck-typed stand-in for dbt's RunResult, built from run_results.json."""

    def __init__(self, data, project_root):
        super().__init__(data)
        self._project_root = project_root

    @property
    def node(self):
        manifest = _dbt_v2_get_manifest(self._project_root)
        return manifest.nodes[self._data['unique_id']]

    def __repr__(self):
        return f"DbtV2RunResult({self._data.get('unique_id')}: {self._data.get('status')})"


class DbtV2RunResults(list):
    """Python's run_dbt returns a RunExecutionResult that is both iterable and
    exposes the same list under a `.results` attribute; mirror that shape."""

    @property
    def results(self):
        return self


class DbtV2CompileResult(DbtV2RunResult):
    """Compile-invocation result. dbt v2 writes `results: []` into
    run_results.json for `compile` (Python emits one result per compiled node
    with `compiled_code` populated), so these are synthesized from the manifest
    plus the files under target/compiled/, see _dbt_v2_compile_results."""

    def __init__(self, data, project_root, compiled_code):
        super().__init__(data, project_root)
        self._compiled_code = compiled_code

    @property
    def node(self):
        node = super().node
        try:
            node.compiled_code = self._compiled_code
        except Exception:
            pass
        return node


def _dbt_v2_compile_results(project_root, start):
    """Synthesize compile results: one per manifest node whose compiled file was
    (re)written by this invocation (mtime >= start)."""
    manifest_path = Path(project_root) / 'target' / 'manifest.json'
    if not manifest_path.exists():
        return None
    with open(manifest_path) as f:
        manifest = json.load(f)
    results = []
    for uid, data in sorted(manifest.get('nodes', {}).items()):
        # Relative to the project root; null for nodes without compiled SQL (seeds).
        compiled = data.get('compiled_path')
        if not compiled:
            continue
        compiled_path = Path(project_root) / compiled
        if not (compiled_path.is_file() and compiled_path.stat().st_mtime >= start):
            continue
        with open(compiled_path) as f:
            compiled_code = f.read()
        results.append(
            DbtV2CompileResult({'unique_id': uid, 'status': 'success'}, project_root, compiled_code)
        )
    return DbtV2RunResults(results) if results else None


def _dbt_v2_hydrate_node(data):
    from dbt.contracts.graph.nodes import (
        AnalysisNode,
        GenericTestNode,
        HookNode,
        ModelNode,
        SeedNode,
        SingularTestNode,
        SnapshotNode,
    )

    resource_type = data.get('resource_type')
    node_class = {
        'model': ModelNode,
        'seed': SeedNode,
        'snapshot': SnapshotNode,
        'analysis': AnalysisNode,
        'operation': HookNode,
        'test': GenericTestNode if data.get('test_metadata') else SingularTestNode,
    }.get(resource_type)
    if node_class is not None:
        try:
            return node_class.from_dict(data)
        except Exception as e:
            sys.stderr.write(
                f"dbt v2 manifest: could not hydrate {data.get('unique_id')} "
                f"into {node_class.__name__} ({e}); falling back to dict wrapper\n"
            )
    return DbtV2Artifact(data)


def _dbt_v2_get_manifest(project_root):
    from dbt.contracts.graph.nodes import SourceDefinition

    path = os.path.join(str(project_root), 'target', 'manifest.json')
    if not os.path.exists(path):
        return None
    with open(path) as f:
        manifest = json.load(f)
    nodes = {uid: _dbt_v2_hydrate_node(data) for uid, data in manifest.get('nodes', {}).items()}
    sources = {}
    for uid, data in manifest.get('sources', {}).items():
        try:
            sources[uid] = SourceDefinition.from_dict(data)
        except Exception:
            sources[uid] = DbtV2Artifact(data)
    return DbtV2Manifest(nodes, sources)


def _dbt_v2_load_catalog(project_root, start):
    catalog_path = Path(project_root) / 'target' / 'catalog.json'
    if not (catalog_path.exists() and catalog_path.stat().st_mtime >= start):
        return None
    with open(catalog_path) as f:
        data = json.load(f)
    try:
        from dbt.artifacts.schemas.catalog import CatalogArtifact

        return CatalogArtifact.from_dict(data)
    except Exception as e:
        sys.stderr.write(
            f"dbt v2 catalog: could not hydrate CatalogArtifact ({e}); "
            f"falling back to dict wrapper\n"
        )
        return DbtV2Artifact(data)


def _dbt_v2_mocked_event_time_end():
    # Upstream microbatch/sample tests control "now" via
    # mock.patch.object(MicrobatchBuilder, 'build_end_time', return_value=dt),
    # an in-process patch the v2 subprocess never sees, so it falls back to
    # Utc::now() and back-fills every daily batch from `begin` to today
    # (~2,400 batches, minutes per run). Detect an active patch and return the
    # mocked end time so it can be forwarded to the CLI.
    from unittest import mock

    from dbt.materializations.incremental.microbatch import MicrobatchBuilder

    build_end_time = MicrobatchBuilder.build_end_time
    if isinstance(build_end_time, mock.Mock):
        return build_end_time()
    return None


# Global flags that take a value and that tests put before the command, as in
# ["--log-level", "debug", "run"]. Every other leading flag is a switch such as --debug.
_VALUED_GLOBAL_FLAGS = {
    '--defer-state',
    '--indirect-selection',
    '--log-file-max-bytes',
    '--log-format',
    '--log-format-file',
    '--log-level',
    '--log-level-file',
    '--log-path',
    '--maximum-seed-size-mib',
    '--partial-parse-file-path',
    '--printer-width',
    '--profile',
    '--record-timing-info',
    '--state',
    '--target',
    '--warn-error-options',
}


def _dbt_v2_command_index(args):
    """Position of the dbt command in args, past any leading global flags."""
    i = 0
    while i < len(args) and args[i].startswith('-'):
        i += 2 if args[i] in _VALUED_GLOBAL_FLAGS else 1
    return i


def _dbt_v2_clock():
    # freezegun (sample_mode) freezes time.time() but not the filesystem clock that stamps
    # the subprocess's artifacts, so the start time is read from a file written right now.
    with tempfile.NamedTemporaryFile() as marker:
        return os.fstat(marker.fileno()).st_mtime


def _dbt_v2_invoke(args):
    # Python's dbtRunner tolerates non-string args (e.g. --limit 5); subprocess doesn't.
    args = [str(a) for a in args]
    at = _dbt_v2_command_index(args)
    command = args[at] if at < len(args) else ''
    subcommand = args[at + 1] if at + 1 < len(args) else ''
    # dbt v2's `docs generate` builds the static docs site from the parquet index and
    # writes no catalog.json; `compile --write-catalog` is the command that produces the
    # catalog.json Python's docs generate returned as a CatalogArtifact.
    is_docs_generate = (command, subcommand) == ('docs', 'generate')
    if is_docs_generate:
        args[at : at + 2] = ['compile', '--write-catalog']
    print(f"\n\nInvoking dbt v2 with {args}")
    start = _dbt_v2_clock()
    project_root = os.getcwd()
    invoke_args = list(args)
    if command in ('run', 'build') and not any(
        a.startswith('--event-time-end') for a in invoke_args
    ):
        mocked_end = _dbt_v2_mocked_event_time_end()
        if mocked_end is not None:
            invoke_args += ['--event-time-end', mocked_end.strftime('%Y-%m-%d %H:%M:%S')]
    # Under FORCE_COLOR v2 colors its output and the plain-text log assertions fail.
    env = {k: v for k, v in os.environ.items() if k != 'FORCE_COLOR'}
    proc = subprocess.run([_DBT_V2_BINARY] + invoke_args, capture_output=True, text=True, env=env)
    output = proc.stdout + proc.stderr
    print(output)
    if is_docs_generate:
        return proc, output, _dbt_v2_load_catalog(project_root, start)
    results = None
    run_results_path = Path(project_root) / 'target' / 'run_results.json'
    if run_results_path.exists() and run_results_path.stat().st_mtime >= start:
        with open(run_results_path) as f:
            run_results = json.load(f)
        # dbt v2's run_results.json includes an entry for every processed
        # node, ephemeral models included; Python's run_results contract omits
        # ephemeral nodes entirely (tests assert on result counts). Filter them
        # here to match the Python artifact shape.
        ephemeral_ids = _dbt_v2_ephemeral_node_ids(project_root)
        results = DbtV2RunResults(
            DbtV2RunResult(r, project_root)
            for r in run_results.get('results', [])
            if r.get('unique_id') not in ephemeral_ids
        )
    # v2 `compile` writes an empty results array; synthesize per-node results
    # (with compiled_code) from target/compiled so tests can assert on them.
    if not results and command == 'compile':
        results = _dbt_v2_compile_results(project_root, start)
    if results is None and (command, subcommand) == ('source', 'freshness'):
        results = _dbt_v2_freshness_results(project_root, start)
    return proc, output, results


def _dbt_v2_freshness_results(project_root, start):
    """`source freshness` reports through target/sources.json, not run_results.json."""
    sources_path = Path(project_root) / 'target' / 'sources.json'
    if not (sources_path.exists() and sources_path.stat().st_mtime >= start):
        return None
    with open(sources_path) as f:
        sources = json.load(f)
    return DbtV2RunResults(DbtV2Artifact(r) for r in sources.get('results', []))


def _dbt_v2_ephemeral_node_ids(project_root):
    manifest_path = Path(project_root) / 'target' / 'manifest.json'
    if not manifest_path.exists():
        return set()
    try:
        with open(manifest_path) as f:
            manifest = json.load(f)
    except Exception:
        return set()
    return {
        uid
        for uid, data in manifest.get('nodes', {}).items()
        if (data.get('config') or {}).get('materialized') == 'ephemeral'
    }


def _dbt_v2_run_dbt(args=None, expect_pass=True, callbacks=None):
    from dbt_common.exceptions import DbtRuntimeError

    if callbacks:
        # Python's dbtRunner feeds in-process event objects to these; the binary only has
        # its logs. Fail loudly so every such test gets an explicit decision.
        pytest.fail(
            'dbt v2 subprocess shim does not forward dbt event callbacks: assert on '
            'artifacts or output instead, or mark the test with skip_on_v2'
        )
    if args is None:
        args = ["run"]
    proc, output, results = _dbt_v2_invoke(args)
    success = proc.returncode == 0
    if not success and results is None:
        # No run_results.json means the invocation died before running nodes
        # (parse/config error). Python's run_dbt propagates those as exceptions
        # regardless of expect_pass; only node-level failures return results.
        raise DbtRuntimeError(f"dbt v2 exited with rc={proc.returncode}\n{output}")
    if expect_pass is not None:
        if expect_pass and not success:
            # Python's run_dbt surfaces failures as DbtRuntimeError subclasses,
            # which upstream negative tests catch with pytest.raises(...).
            raise DbtRuntimeError(f"dbt v2 exited with rc={proc.returncode}\n{output}")
        assert success == expect_pass, (
            f"dbt v2 exit state did not match expected (rc={proc.returncode})\n{output}"
        )
    return results


def _dbt_v2_run_dbt_and_capture(args=None, expect_pass=True):
    from dbt_common.exceptions import DbtRuntimeError

    if args is None:
        args = ["run"]
    proc, output, results = _dbt_v2_invoke(args)
    success = proc.returncode == 0
    if not success and results is None:
        # Mirror Python: invocation-level failures (parse/config) raise even
        # when expect_pass=False.
        raise DbtRuntimeError(f"dbt v2 exited with rc={proc.returncode}\n{output}")
    if expect_pass is not None:
        assert success == expect_pass, (
            f"dbt v2 exit state did not match expected (rc={proc.returncode})\n{output}"
        )
    return results, output


def patch_run_dbt_for_v2():
    """Point dbt.tests.util's runners at the dbt v2 binary. No-op on Python dbt."""
    if not is_dbt_v2():
        return
    import dbt.tests.util as dbt_tests_util

    dbt_tests_util.run_dbt = _dbt_v2_run_dbt
    dbt_tests_util.run_dbt_and_capture = _dbt_v2_run_dbt_and_capture
    dbt_tests_util.get_manifest = _dbt_v2_get_manifest
