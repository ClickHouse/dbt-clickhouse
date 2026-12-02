"""Shared helpers for running the integration suite on dbt Core v2 as well as dbt Core 1.x.

dbt Core v2 (the Rust engine, dbt-labs/dbt) turns several dbt 1.10 deprecations into
parse errors. The helpers here rewrite inherited fixtures into the forms both engines
accept, so the same tests run on either one.
"""

import yaml

# ---------------------------------------------------------------------------
# Migration of deprecated generic-test yml forms.
#
# Many test fixtures inherited from the dbt-tests-adapter package still use the
# deprecated schema.yml forms: custom test arguments directly under the test
# name, and config keys like `severity` at the test's top level. Python dbt
# only warns about these; dbt core v2 fails the parse (dbt1159). Upstream has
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


# dbt 1.10 deprecations (hard errors in dbt core v2): node-level `docs`,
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
# dbt core v2 only accepts resource configs in the `+key` form (unprefixed keys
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
