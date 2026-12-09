# dbt-clickhouse on dbt v2: the PR workflow

For people and coding agents porting ClickHouse adapter changes between this repository and dbt v2. dbt v2 is the Rust rewrite of dbt, developed in [`dbt-labs/dbt`](https://github.com/dbt-labs/dbt). Adapters are not separate packages there: the ClickHouse adapter is Rust code inside that repository plus a copy of this repository's macros. Both engines must behave the same for ClickHouse users, and that parity is kept change by change: a ClickHouse change made here is ported to v2, and a ClickHouse change made in v2 is ported here. This document is the whole procedure, from the environment to the PR. The root `AGENTS.md` and `CONTRIBUTING.md` still govern everything Python, and the `dbt` checkout's `AGENTS.md` and `.agents/adapters.md` govern the Rust. The initial port was tracked in [#660](https://github.com/ClickHouse/dbt-clickhouse/issues/660), now closed.

## 1. The two repositories

| | dbt Core 1.x (this repository) | dbt v2 (`dbt-labs/dbt`) |
|---|---|---|
| Adapter logic | `dbt/adapters/clickhouse/*.py` | Rust, in the ClickHouse sub-module of each engine "vertical" (section 4) |
| Macros | `dbt/include/clickhouse/macros/` (the source of truth) | `crates/dbt-loader/src/dbt_macro_assets/dbt-clickhouse/macros/` (a byte-identical copy) |
| Config keys | accepted freely | registered in `crates/dbt-schemas`; unknown keys are hard errors |
| Driver | `clickhouse-connect` / `clickhouse-driver` | ADBC `adbc_clickhouse` (Arrow), version pinned in `crates/dbt-adbc` |
| Tests | `tests/integration` with Python dbt | the same `tests/integration` against the v2 binary, plus record/replay tests in `crates/dbt-sa-adapter-tests` |
| Changelog | `CHANGELOG.md`, see `CONTRIBUTING.md` | `changie new` from the checkout root, never YAML by hand |

Rules that hold for every change:

1. **Every ClickHouse adapter change should be checked to validate if it should be ported or not.** A change to the adapter or the macros here gets its v2 port (Rust, macro sync, config keys registered), and a ClickHouse change that lands in `dbt-labs/dbt` gets its port here. The port is planned with the change, not left for later, and each PR links its counterpart. Some changes may be exclusive to the things that are exclusive in each adapter, so in that case a port may not be needed if the issue that's fixing is not present in the other.
2. **Macros are byte-identical between repositories.** When the two engines need different text, change both sides into a form both can share, and make sure to include it in both places. A divergence that cannot be removed is documented with the reason.
3. **In V2, differentiate between ClickHouse-adapter changes and changes in the adapter itself that would also affect other databases.** For example a test may fail on v2 for an engine-generic reason (a missing CLI flag, error wording, a warning that became an error), do not edit engine crates. Inform me about this situation. We may decide to gate the test here with `is_dbt_v2()` or `skip_on_v2(reason)` from `tests/integration/adapter/v2_compatibility.py`, and inform with an upstream issue if v2 itself should change. An agent does not file the issue: it reports the gated variant to add here or the issue for the maintainer to file.
4. **Complete ports, not green tests.** Port the whole behaviour (error paths, validations, edge cases) and unit-test what no integration test exercises. A test that flips on the other engine is the evidence, not the goal.
5. **This repository's `tests/integration` is the parity suite.** The same tests run on Python dbt and on the v2 binary (section 2), and the record/replay tests in v2 only cover the Rust adapter's own behaviour. A feature or fix shared by both engines therefore has integration tests here, whichever side the change starts on. When `dbt-tests-adapter` already ships tests for the feature or fix, bring those in first (extend its base classes, as the root `AGENTS.md` describes) and add ClickHouse-specific tests only for what they do not cover.

## 2. Environment

### Checkouts and tools

- `dbt-labs/dbt` cloned next to this repository as `../dbt`, on `main`. Any other location works, the commands below assume this one.
- Rust through rustup. Plain `cargo` run from inside the `dbt` checkout follows its `rust-toolchain.toml`, which is what CI uses. `which -a cargo` must list only `~/.cargo/bin/cargo`: a Homebrew or system cargo ignores the pin and its fmt/clippy results diverge from CI. The pin follows the current directory, so `cd` into the checkout first.
- `cargo install cargo-nextest --locked` for the record/replay tests.
- Recommended: sccache (`brew install sccache`, then `rustc-wrapper = "sccache"` under `[build]` in `~/.cargo/config.toml`). Dependencies compile once for every checkout and worktree. Leave incremental compilation on: sccache passes the workspace crates through uncached.
- This repository's Python environment and the ClickHouse test cluster, set up as the root `CONTRIBUTING.md` describes (Set Up Environment, then Running Tests and its Test configuration for `test.env`). Every `pytest` in this document runs from that environment, and the v2 runs use the same cluster and the same `test.env`. The cluster is shared with everything else on the machine: never stop it or drop databases you did not create unless asked.
- Read `dbt-labs/dbt`'s own `AGENTS.md` and `.agents/adapters.md` once: match existing style, keep changes minimal, scope cargo commands with `-p <crate>`.

Make sure to validate that this is still the case in v2. Update the docs if some of the building steps need to change.

### The v2 binary

```bash
cd ../dbt && cargo build -p dbt-sa-cli    # lands in target/debug/dbt
```

Three properties of debug builds matter:

- They read the macro files from the checkout at run time. A macro-only change needs no rebuild, and the checkout's branch decides which macros run, whatever commit the binary was built from. A checkout on `2.0.latest` with a binary built from `main` fails half the suite for that reason alone.
- `debug_assert!`s fire in them. When a whole family of tests dies with a `panic:` line, look for a `debug_assert!` before blaming adapter code.
- The version number is the last release, not the commit: `main` builds report `2.0.11` for weeks. The test output prints the commit (`v1.1.0b1-NNNN-g<hash>`), check it against the checkout before trusting a run.

### Running the integration suite on either engine

`tests/integration/adapter/v2_compatibility.py` holds everything v2-specific the suite shares, and `tests/integration/conftest.py` switches the suite to the v2 engine when `DBT_CH_TEST_V2_BINARY` is set. `run_dbt`, `run_dbt_and_capture` and `get_manifest` then shell out to that binary; project scaffolding, schema setup and `project.run_sql` assertions still go through the Python adapter. Unset, the suite runs Python dbt as usual.

One variable selects the engine, everything else is the root `CONTRIBUTING.md` setup. A relative binary path is resolved from this checkout:

```bash
pytest tests/integration/adapter/<suite>                                                # dbt Core 1.x
DBT_CH_TEST_V2_BINARY=../dbt/target/debug/dbt pytest tests/integration/adapter/<suite>   # dbt v2
```

Add `-n 10 --dist loadscope` for a parallel run. `--dist loadscope` is mandatory: the project fixtures are class-scoped and the default distribution would split a class across workers.

What the shim adapts, so you can tell an engine difference from an adapter bug:

- Results come from `target/run_results.json` and `target/manifest.json`, rebuilt into the objects the tests expect. Ephemeral nodes are filtered out, as in Python.
- `docs generate` runs as `compile --write-catalog` (v2's `docs generate` writes no `catalog.json`).
- `compile` results are rebuilt from the files the manifest's `compiled_path` points at (v2 writes an empty results array).
- `source freshness` results come from `target/sources.json`. v2 writes the statuses capitalized (`Warn`), so tests compare them lowercased.
- A mocked microbatch clock is forwarded as `--event-time-end`. `freezegun` cannot reach the Rust process, and the shim takes its own start time from the filesystem so a frozen Python clock cannot make it accept stale artifacts.
- Leading global flags (`["--debug", "run"]`) are skipped when looking for the command, and `FORCE_COLOR` is removed from the subprocess environment because colored output breaks plain-text log assertions.

Not supported: dbt event callbacks and Python-format log capture (`run_dbt_and_capture` returns the binary's stdout and stderr). A test that passes `callbacks=` fails on v2 with an explicit message: rewrite it against artifacts or output, or mark it `skip_on_v2`.

### Record/replay tests

`dbt-labs/dbt`'s `crates/dbt-sa-adapter-tests` runs dbt commands on small projects against a real server, records every query and result once, and replays the recordings offline afterwards. The ClickHouse cases are `adapters_clickhouse_*` in `tests/adapter/clickhouse.rs`.

```bash
cd ../dbt
RUST_MIN_STACK=134217728 cargo nextest run -p dbt-sa-adapter-tests --no-fail-fast -E 'test(adapters_clickhouse)'
```

- Use `cargo nextest`, as CI does: plain `cargo test` shares one process ("Failed to set-up tracing") and the bare test binary swallows the `debug:warning=static analysis…` line the goldens contain. `RUST_MIN_STACK` is needed on macOS, where the debug-build compile path overflows the default test-thread stack. `FORCE_COLOR` must be unset.
- Replay needs no server and no profile.
- A change to the SQL a case issues means re-recording that case and shipping the new recordings and goldens with the PR. Goldens are never hand-edited. Recording needs a 26.3 server and this profile in `~/.dbt/profiles.yml`. The top-level key must stay `fusion_tests`, the name `crates/dbt-test-utils/src/profiles.rs` looks up with no override. The schema is replaced per test, keep the other values unchanged because recordings match queries by their SQL text.

  ```yaml
  fusion_tests:
    target: clickhouse
    outputs:
      clickhouse:
        type: clickhouse
        host: localhost
        port: 8123
        user: default
        password: ''
        secure: false
        schema: v2_tests
        threads: 4
  ```

  Record with:

  ```bash
  GOLDIE_UPDATE=1 ADAPTER_RECORD=1 RUST_MIN_STACK=134217728 cargo nextest run -p dbt-sa-adapter-tests -E 'test(adapters_clickhouse_<case>)'
  ```

- An adapter method registered as `Pure` is neither recorded nor replayed (section 4).

### Testing a local ADBC driver build

Debug binaries can load a locally built driver instead of the pinned release: export `DISABLE_CDN_DRIVER_CACHE=1` and place the library as `lib/dbt/libadbc_clickhouse.dylib` (`.so` on Linux) at the root of the checkout. A library left there is also found without the variable, so move it out to test the released driver. Record the driver version in the PR.

### Working on several changes at once

One worktree per change keeps builds and macro state apart. From `../dbt`: `git worktree add ../dbt-work/<slug> -b clickhouse-<slug> origin/main`, then seed its cargo cache with `cp -Rc target ../dbt-work/<slug>/target` (APFS clone, on Linux `cp -R --reflink=auto`) so the first build is incremental. Keep a copy of the binary built before your change (`cp target/debug/dbt ../dbt-work/<slug>-baseline-dbt`): running the touched suites with it and with the new binary shows exactly which tests your change flips. Point `DBT_CH_TEST_V2_BINARY` at the binary you mean. An agent creates a worktree or switches a branch only when the task says so.

## 3. Making the change

- **v1 to v2.** Start from the Python code in `dbt/adapters/clickhouse/` and the macros in `dbt/include/clickhouse/macros/`. Decide the landing sites, the adapter methods and the config keys to register (section 4). If the change needs engine-generic work, stop and raise it: that is an upstream issue, not a ClickHouse PR. This repository changes only through tests (new ones run on both engines, engine differences gated) and macro changes that keep both engines working.
- **v2 to v1.** Start from the Rust change, its macro edits and its record/replay cases. Port the behaviour into the Python adapter and the macros here, following the root `CONTRIBUTING.md`, and sync the macro copy.
- **Tests first.** List the integration tests here that should flip on the target engine. If none exercises the behaviour, add them before porting, starting from `dbt-tests-adapter`: when it ships tests for the feature or fix, bring them into `tests/integration/adapter` (the `dbt.tests.adapter` base classes come with the dev dependencies, extend them the way the root `AGENTS.md` describes), then write ClickHouse-specific tests for what they miss. These tests run on both engines and are the specification of the port. When a test is impossible, define the live check that will prove it (`system.query_log`).
- **Macros.** Edit this repository's copy, check that v1 still passes, then copy the file byte for byte into the checkout. Macro-only edits need no rebuild.
- **Tests in this repository run on both engines.** An engine difference is gated with `is_dbt_v2()` or `skip_on_v2(reason)`, never by weakening the assertion. The harness already rewrites the deprecated yml forms upstream fixtures still use (`conftest.py` runs every fixture through `migrate_project_files` and `migrate_project_config`), so tests need no migration code.

## 4. Code conventions for the Rust side

### Where ClickHouse code lives

The adapter layer is modularized by vertical, and each vertical is split by data warehouse ([review of dbt-labs/dbt#16873](https://github.com/dbt-labs/dbt/pull/16873#discussion_r4460148207)). A ClickHouse file goes into the ClickHouse sub-module of the vertical it belongs to, never under `metadata/clickhouse/` only because it is ClickHouse code.

Use this as a guide and not as an strong requirement. Make sure to update this guide if something change:

| Vertical | ClickHouse sub-module | What goes there |
|---|---|---|
| metadata | `crates/dbt-adapter/src/metadata/clickhouse/mod.rs` | catalog SQL, server probes, settings rendering, DESCRIBE logic, freshness |
| statement splitting | `crates/dbt-adapter/src/stmt_splitter/clickhouse.rs` | the ClickHouse statement scanner |
| engine | `crates/dbt-adapter-engine/src/clickhouse/` | connection bootstrap (`ensure_database`), the `ClickHouseCapabilities` type, SQL helpers shared by the engine and the metadata adapter |
| auth | `crates/dbt-auth/src/clickhouse/mod.rs` | `profiles.yml` to ADBC driver options |
| macros | `crates/dbt-loader/src/dbt_macro_assets/dbt-clickhouse/macros/` | byte-identical copy of this repository's `dbt/include/clickhouse/macros/` |

A vertical with no ClickHouse sub-module yet gets one, shaped like another database's adapter siblings.

Inside `crates/dbt-adapter`, three layers:

- `metadata/clickhouse/mod.rs` holds all ClickHouse domain logic of the metadata vertical and its unit tests. Functions that need the adapter take `&AdapterImpl` as the first parameter (Databricks precedent: `DatabricksMetadataAdapter::get_engine_version`). No `clickhouse_` name prefixes, the module path already says it.
- `adapter/adapter_impl.rs` holds only the Jinja-facing entry-point methods, which delegate to `metadata::clickhouse`, plus pure profile reads inlined at use sites.
- `adapter/mod.rs` (`Adapter`) routes only: it parses Jinja args and kwargs with `ArgsIter` and passes them raw to the `AdapterImpl` method. Any transformation (for example rendering a `SETTINGS` clause from a `query_settings=` kwarg) happens in the ClickHouse arm of `adapter_impl.rs`.

Every new adapter method name must be registered in `crates/dbt-adapter/src/time_machine/semantic.rs`, or debug builds panic at run time. The category matters for record/replay: a method backed by a server probe or a catalog query is `MetadataRead`, never `Pure`. `Pure` methods are neither recorded nor replayed, so replay would re-evaluate the probe as false and issue statements no recording contains.

### Python-signature annotations on dispatch arms

Each ClickHouse dispatch arm in `call_method_impl` (`adapter/mod.rs`) carries a compact one-line annotation of the Python adapter method's signature, so the Rust arg parsing can be checked against the Python adapter:

```rust
"get_model_settings" => {
    // model: dict, engine: str = "MergeTree" -> SETTINGS section of CREATE DDL
    self.get_model_settings(state, args)
}
```

Add one for every new method and keep it when refactoring an arm. A `/// see [...]` doc link alone does not replace it.

### Borrow, connections and helpers

- No `Arc::clone` when the callee only needs a reference. If a function takes `&dyn AdapterEngine`, pass `engine.as_ref()`.
- Do not create connections inside helper functions ([review of dbt-labs/dbt#16156](https://github.com/dbt-labs/dbt/pull/16156)). Take `&mut dyn Connection` as a parameter and let the caller own its lifecycle.
- Do not wrap statement creation into a `(conn, sql) -> stmt` helper. Inline `new_statement` + `set_sql_query` at each site.
- A helper with a single caller is inlined into it.

### Config keys are registered, and travel with the macro that renders them

v2 hard-errors (dbt1060) on unknown model-config keys and validates which resource types a key applies to. Every key a ClickHouse macro consumes is registered in `crates/dbt-schemas/src/schemas/project/configs/`:

- `common.rs`: a `WarehouseSpecificNodeConfig` field with its `#[warehouse(valid(...))]` resource scope, plus the `_eq` binding, the `&&` chain and the `log_state_mod_diff` tuple.
- `model_config.rs`: the `+key` renamed field and both `From` impls.
- The `None`-literal files `data_test_config.rs`, `seed_config.rs`, `snapshot_config.rs`, `source_config.rs`, `unit_test_config.rs` (compiler-enforced, E0063 if missed), with a real `+key` field on every `Project<X>Config` whose resource type is in the key's scope.
- `warehouse_scope.rs`: no `KNOWN_DEPARTURES` entry for ClickHouse keys.

Worked examples on main: `inserts_only`, `projections`, `sharding_key`, `disable_on_cluster`. A key is registered in the PR that adds the macro rendering it, never ahead of it. `cargo test -p dbt-schemas --lib` is the drift guard.

### Comments

Minimal, never duplicated. Keep only what the code cannot say: the v1 provenance reference (`impl.py`, `dbclient.py`, the upstream macro name, in one short line), a deliberate divergence, or a non-obvious why. Document a fact once, on the trait method or type, and use a one-line pointer elsewhere. Drop test comments that narrate the assertions and doc comments that paraphrase a five-line function.

## 5. When is the PR ready

Everything below green, on the side the change touches. For a port, that is usually both sides.

**Rust side**, from the `dbt` checkout:

1. `cargo build -p dbt-sa-cli`, warning-free.
2. `cargo test -p dbt-adapter --lib`, and `cargo test -p dbt-schemas --lib` whenever config keys were registered.
3. The record/replay cases pass (section 2). A case whose SQL legitimately changed is re-recorded.
4. `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings`, both clean.
5. `git status` shows only intended files, `Cargo.lock` excluded, and the comments the diff adds follow section 4 (`git diff -U0 | grep -E '^\+.*//'` lists them).
6. Macro byte-identity, from this repository: `diff -r dbt/include/clickhouse/macros ../dbt/crates/dbt-loader/src/dbt_macro_assets/dbt-clickhouse/macros` lists only documented divergences.
7. `/adapters-critic` (a skill in the `dbt` checkout) on the diff.
8. A changelog entry from `changie new`.

**Python side**, from this repository: `make lint`, and a `CHANGELOG.md` entry as `CONTRIBUTING.md` describes.

**Both engines**:

9. The suites the change touches pass on Python and on v2. A new test passes on both, or its difference is gated with a reason. The tests that flip are the ones the change targets, and neighbouring suites did not move.
10. A change to shared code (driver, connection bootstrap, statement splitting, relation cache) gets the full suite on v2 before and after it, on the three-node cluster (`--junitxml` on both runs, then compare the failing sets). An agent asks before starting a full-suite run. A test that differs between two runs of the same binary is flaky: report it separately, never as a regression or a fix.
11. Behaviour no test can see is proven with a live check (`system.query_log`) written up in the PR.

**The PR description** states what changed on each side, two to four user-facing before/after examples, the suites run per engine with their results and the tests that flipped, regressions (zero or justified), the record/replay result, the integration tests still missing, and the link to the counterpart PR. An agent's task report has the same content, plus what is left running or uncommitted.

## 6. Reading v2 results

Failures that are not the adapter's:

- `TestMVWithExplicitTargetForcesOnSchemaChangeFailInTable` is timing-dependent: v2 fills the relation cache lazily during execution (dbt-labs/dbt#16454).
- `compile` renders a node and its `ref()` parents concurrently when static analysis is off (dbt-labs/dbt#17414). `test_adapter_methods.py` pins v2 to one worker with `DBT_NO_PARALLEL` until it is fixed.
- On server 26.3 a v2 `SELECT` that returns a `UUID` column fails with `UNKNOWN_TYPE`. Server-side Arrow support for it arrives in 26.7.
