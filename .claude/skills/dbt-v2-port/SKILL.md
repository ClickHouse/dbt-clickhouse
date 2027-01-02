---
name: dbt-v2-port
description: Port a ClickHouse adapter change between dbt-clickhouse (dbt Core 1.x) and dbt v2 (the Rust rewrite in dbt-labs/dbt), run the integration suite on the v2 binary, and check that a v2 PR is ready. Use when a task mentions dbt v2, the v2 binary, DBT_CH_TEST_V2_BINARY, a v1 to v2 or v2 to v1 port, syncing macros with the dbt checkout, or the record/replay tests.
---

# Porting a ClickHouse change between dbt Core 1.x and dbt v2

`CONTRIBUTING_v2.md` at the repository root holds the facts this skill relies on: the two repositories and the parity rules (section 1), the environment and how to run the suite on either engine (section 2), the Rust conventions and config key registration (section 4) and the known engine differences (section 5). Read the section a step points to before doing that step. The root `AGENTS.md` and `CONTRIBUTING.md` still govern everything Python.

## Making the change

- **v1 to v2.** Start from the Python code in `dbt/adapters/clickhouse/` and the macros in `dbt/include/clickhouse/macros/`. Decide the landing sites, the adapter methods and the config keys to register (`CONTRIBUTING_v2.md` section 4). If the change needs engine-generic work, stop and raise it: that is an upstream issue, not a ClickHouse PR. This repository changes only through tests (new ones run on both engines, engine differences gated) and macro changes that keep both engines working.
- **v2 to v1.** Start from the Rust change, its macro edits and its record/replay cases. Port the behaviour into the Python adapter and the macros here, following the root `CONTRIBUTING.md`, and sync the macro copy.
- **Tests first.** List the integration tests here that should flip on the target engine. If none exercises the behaviour, add them before porting, starting from `dbt-tests-adapter`: when it ships tests for the feature or fix, bring them into `tests/integration/adapter` (the `dbt.tests.adapter` base classes come with the dev dependencies, extend them the way the root `AGENTS.md` describes), then write ClickHouse-specific tests for what they miss. These tests run on both engines and are the specification of the port. When a test is impossible, define the live check that will prove it (`system.query_log`).
- **Macros.** Edit this repository's copy, check that v1 still passes, then copy the file byte for byte into the checkout. Macro-only edits need no rebuild.
- **Tests in this repository run on both engines.** An engine difference is gated with `is_dbt_v2()` or `skip_on_v2(reason)` from `tests/integration/adapter/v2_compatibility.py`, never by weakening the assertion. The harness already rewrites the deprecated yml forms upstream fixtures still use (`conftest.py` runs every fixture through `migrate_project_files` and `migrate_project_config`), so tests need no migration code.

## When is the PR ready

Everything below green, on the side the change touches. For a port, that is usually both sides.

**Rust side**, from the `dbt` checkout:

1. `cargo build -p dbt-sa-cli`, warning-free.
2. `cargo test -p dbt-adapter --lib`, and `cargo test -p dbt-schemas --lib` whenever config keys were registered.
3. The record/replay cases pass (`CONTRIBUTING_v2.md` section 2). A case whose SQL legitimately changed is re-recorded.
4. `cargo fmt --all --check` and `cargo clippy --workspace --all-targets -- -D warnings`, both clean.
5. `git status` shows only intended files, `Cargo.lock` excluded, and the comments the diff adds follow `CONTRIBUTING_v2.md` section 4 (`git diff -U0 | grep -E '^\+.*//'` lists them).
6. Macro byte-identity, from this repository: `diff -r dbt/include/clickhouse/macros ../dbt/crates/dbt-loader/src/dbt_macro_assets/dbt-clickhouse/macros` lists only documented divergences.
7. `/adapters-critic` (a skill in the `dbt` checkout) on the diff.
8. A changelog entry from `changie new`.

**Python side**, from this repository: `make lint`, and a `CHANGELOG.md` entry as `CONTRIBUTING.md` describes.

**Both engines**:

9. The suites the change touches pass on Python and on v2. A new test passes on both, or its difference is gated with a reason. The tests that flip are the ones the change targets, and neighbouring suites did not move.
10. A change to shared code (driver, connection bootstrap, statement splitting, relation cache) gets the full suite on v2 before and after it, on the three-node cluster (`--junitxml` on both runs, then compare the failing sets). An agent asks before starting a full-suite run. A test that differs between two runs of the same binary is flaky: report it separately, never as a regression or a fix.
11. Behaviour no test can see is proven with a live check (`system.query_log`) written up in the PR.

**The PR description** states what changed on each side, two to four user-facing before/after examples, the suites run per engine with their results and the tests that flipped, regressions (zero or justified), the record/replay result, the integration tests still missing, and the link to the counterpart PR. An agent's task report has the same content, plus what is left running or uncommitted.
