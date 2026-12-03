# Contribution Guide for dbt-ClickHouse Adapter

## Introduction

Thank you for considering contributing to the dbt-ClickHouse adapter! We value your contributions and appreciate your
efforts to improve the adapter. This guide will help you get started with the contribution process.

## Getting Started

### 1. Fork the Repository

Start by forking the repository on GitHub. This will create a copy of the repository under your own GitHub account.

### 2. Set Up Environment

* Make sure Python is installed locally, please refer to [dbt's python compatibility](https://docs.getdbt.com/faqs/Core/install-python-compatibility) (We recommend using version 3.12+).
* Create a dedicated virtual environment (optional but recommended)
* Install the local project as an editable package with the `dev` dependency group from `pyproject.toml`:

    ```bash
    # using pip 25.1+:
    pip install -e . --group dev
    ```

* Verify the package was installed successfully:

    ```bash
    pip list | grep dbt-clickhouse
    ```

  the package will be directed to your local project.

### 3. Create a Branch

Create a new branch for your feature or bug fix, please make sure to follow

```bash
git checkout -b my-new-feature
```

### 4. Make Your Changes

Make the necessary changes in your branch. Ensure that your code follows the existing style and conventions used in the
project.
We strongly recommend to stick to [this](https://www.conventionalcommits.org/en/v1.0.0/) official commit message conventions.

### 5. Run Linting

After making code changes to Python files, **always run `make lint`** to check for formatting and type errors:

```bash
make lint
```

Fix any issues before proceeding. This runs:

* `ruff format` - code formatting
* `ruff check` - linting and import sorting
* `mypy` - type checking
* `yamllint` - YAML validation

### 6. Add or Adjust Tests

The project tests are located under the `test` folder. Please look for the relevant test associated with
your changes, and adjust it. If not such test, please create one.

### 7. Run The Tests

See [Running Tests](#running-tests) for more information.

> **Important:** Please make sure the tests are running successfully before pushing your code.

### 8. Create a PR

Create a pull request from your forked repository to the main one, include the following:

* In case this is your first contribution, make sure to sign ClickHouse's CLA.
* Link the related issue to your PR.
* Add a sensible description of the feature/issue and detail the use case.
* Make sure to update [CHANGELOG.md](CHANGELOG.md).

## Updating the Changelog

Add a user-facing entry to the unreleased section at the top of [CHANGELOG.md](CHANGELOG.md). Readers scan it when upgrading, so keep it short: what changed, and who it applies to if that is not obvious. Implementation details belong in the PR.

```
* Add an optional `external_id` argument to `clickhouse_s3source()` for S3 role-based access ([#698](https://github.com/ClickHouse/dbt-clickhouse/pull/698)).
```

* One or two sentences. Put it under **Breaking Changes**, **New Features**, **Improvements**, **Bugs**, or **Repository maintenance**.
* **Breaking Changes** comes first and lists anything that can make an existing project fail or behave differently after upgrading.
  Say who is affected and what to change.
  A fix that is also breaking gets an entry in both sections, each stating its own part.
* Link the **pull request** at the end, not the issue.

## Updating the Documentation

The public `dbt-clickhouse` documentation is maintained in
[`docs`](docs) directory and published on the
[ClickHouse website](https://clickhouse.com/docs/integrations/dbt). Update the
vendored source in this repository rather than the mirrored copy in
`ClickHouse/ClickHouse`.

Documentation changes are verified against the ClickHouse Mintlify site in CI.
The sync workflow opens or refreshes a pull request in `ClickHouse/ClickHouse`
after a release, when run manually, or when a merged pull request has the
`sync-docs` label.

## Running Tests

This adapter passes all of dbt basic tests as presented in dbt's [official docs](https://docs.getdbt.com/docs/contributing/testing-a-new-adapter#testing-your-adapter).
Use `pytest tests` to run tests.

There are two ways to run the integration tests:

**Sequential (default):**  
```shell
# If you add DBT_CH_TEST_USE_DOCKER=True, as an environment variable or in the test.env file, pytest will automatically start and stop the ClickHouse cluster from tests/integration/docker-compose.yml for you.
pytest tests
```
**Parallel:** 
This method is incompatible with `DBT_CH_TEST_USE_DOCKER=True`. You need to start and stop the Docker container yourself. You can use the tests docker compose file to start the ClickHouse cluster:

```shell
docker compose -f tests/integration/docker-compose.yml up -d
```

And then:
```shell
pytest tests -n 10 --dist loadscope
```

#### Test configuration

You can customize the test environment via environment variables. We recommend doing so with the pytest `pytest-dotenv` plugin combined with root level `test.env`
configuration file (this file should not be checked into git).  The following environment variables are recognized:

1. DBT_CH_TEST_HOST - Default=`localhost`
2. DBT_CH_TEST_USER - your ClickHouse username. Default=`default`
3. DBT_CH_TEST_PASSWORD - your ClickHouse password. Default=''
4. DBT_CH_TEST_PORT - ClickHouse client port. Default=8123 (The default is automatically changed to the correct port if DBT_CH_TEST_USE_DOCKER is enabled)
5. DBT_CH_TEST_DB_ENGINE - Database engine used to create schemas.  Defaults to '' (server default)
6. DBT_CH_TEST_USE_DOCKER - Set to True to run clickhouse-server docker image (see [tests/integration/docker-compose.yml](./tests/integration/docker-compose.yml)).  Requires docker-compose. Default=False
7. DBT_CH_TEST_CH_VERSION - ClickHouse docker image to use.  Defaults to `latest`
8. DBT_CH_TEST_INCLUDE_S3 - Include S3 tests.  Default=False since these are currently dependent on a specific ClickHouse S3 bucket/test dataset
9. DBT_CH_TEST_CLUSTER_MODE - Use the profile value
10. DBT_CH_TEST_CLUSTER - ClickHouse cluster name, if DBT_CH_TEST_USE_DOCKER set to true, only `test_replica` and `test_shard` is valid (see tests/test_config.xml for cluster settings)
11. DBT_CH_TEST_DRIVER - Specifies the protocol for making requests to ClickHouse. Defaults to `http` but automatically switches to `native` when `DBT_CH_TEST_PORT` is set to `10900`, `9000` or `9440`.

### Example Configurations

Local development using the docker compose file included (cluster start/stop will be managed by the tests; sequential runs only, see above)

```env
DBT_CH_TEST_USE_DOCKER=True
DBT_CH_TEST_CLUSTER=test_replica
DBT_CH_TEST_CLUSTER_MODE=true
```

If you want to run tests against ClickHouse Cloud you can use:

```env
DBT_CH_TEST_HOST=my.host.name.clickhouse.com  
DBT_CH_TEST_PASSWORD=password  
DBT_CH_TEST_CLOUD=true
DBT_CH_TEST_PORT=8443
```

## Inspecting Generated Queries

Use `dbt compile` to see the SQL queries that dbt is building. This is useful for debugging macro logic and understanding what queries will be executed against ClickHouse.

## Local Debugging

Interesting links:

* [dbt debug() method documentation](https://docs.getdbt.com/reference/dbt-jinja-functions/debug-method)
* [Guide to Jinja debugging](https://docs.getdbt.com/blog/guide-to-jinja-debug)

### TL, DR: enabling macro debugging

Set the environment variable to enable macro debugging:

```bash
export DBT_MACRO_DEBUGGING=1
```

And insert a breakpoint in your Jinja template:

```jinja2
{{ debug() }}
```

Then you can execute normally your `dbt` command and see that it will stop at the breakpoint. For pytest, add `-s` to Additional Arguments to see debug output.

Once in the debugger, you can inspect available variables using these commands. Take into account jinja adds prefix like `l_1_` to the variables:

```python
# List available variables
locals().keys()
# See variable content
locals()['<variable>']
# If it's an object, you can see its attributes with
locals()['<variable>'].__dict__
```

### TL, DR: pdb Commands

Reference: [Python pdb debugger commands](https://docs.python.org/3/library/pdb.html#debugger-commands)

| Command | Description |
| :------ | :---------- |
| `c(ontinue)` | Continue execution |
| `s(tep)` | Step into functions |
| `n(ext)` | Execute next line (step over) |
| `r(eturn)` | Continue until current function returns |

### Raising Exceptions and adding logs in Jinja

**Raise a compiler error: [dbt exceptions documentation](https://docs.getdbt.com/reference/dbt-jinja-functions/exceptions)**

```jinja2
{{ exceptions.raise_compiler_error('message') }}
```

**Log a warning: [dbt warnings documentation](https://docs.getdbt.com/reference/dbt-jinja-functions/exceptions)**

Remeber to execute your `dbt` commands with

```jinja2
{% do exceptions.warn("Invalid `number`. Got: " ~ number) %}
```
