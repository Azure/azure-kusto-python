# Contributing to Azure Python SDK

If you would like to become an active contributor to this project please
follow the instructions provided in [Microsoft Azure Projects Contribution Guidelines](https://azure.github.io/azure-sdk/python_documentation.html).

## Prerequisites

### Cluster
In order to run E2E tests, you need a Kusto database you have admin rights on.
A Kusto free cluster is the easiest way to acquire one.
You can cerate a free Kusto cluster here: https://dataexplorer.azure.com/home

Make sure you set streaming ingestion to enabled in the cluster's configuration:  
https://learn.microsoft.com/en-us/azure/data-explorer/ingest-data-streaming?tabs=azure-portal%2Ccsharp


### Tools

The project uses [uv](https://docs.astral.sh/uv/) as the project manager.
You will need to install it in order to develop on this project.  

See [Installing uv](https://docs.astral.sh/uv/getting-started/installation/).

Additionally, the project uses [poethepoet](https://poethepoet.natn.io/index.html) as the task runner.

You can install it with uv:

```bash
uv tool install poethepoet

poe <command>
```

Or you can use `uvx` to use it directly without installing:

```bash
uvx poe <command>
```


### Environment Variables

Some tests require you to set environment variables to run.

The project supports a .env file, which you can create in the root of the project.  
See [.env.example](./.env.example) for an example of a .env file.

#### E2E Tests Environment Variables

```shell
ENGINE_CONNECTION_STRING=<Your cluster URI> # Format: https://<cluster_name>.<region>.kusto.windows.net
DM_CONNECTION_STRING=<Your ingest cluster URI> # Optional - if not set, will infer from ENGINE_CONNECTION_STRING. Format: https://ingest-<cluster_name>.<region>.kusto.windows.net
TEST_DATABASE=<The name of the database>
```

The E2E tests authenticate with [DefaultAzureCredential](https://learn.microsoft.com/en-us/python/api/azure-identity/azure.identity.defaultazurecredential?view=azure-python).

It is recommended to use the [azure cli](https://learn.microsoft.com/en-us/cli/azure/install-azure-cli?view=azure-cli-latest) command `az login` to authenticate with your Azure account to run the tests.

The database-principals test expects the authenticated principal to have a directly assigned database role.
If access is inherited, set `TEST_EXPECTED_PRINCIPAL_FQN` to an existing principal with a directly assigned role in the test database.

#### Token Provider Tests

To run the optional `token_provider` tests, you will need to set the booleans at the top of the file `test_token_providers.py` and the following environment variables in addition to the previous ones:
```shell
# app key provider:
AZURE_CLIENT_ID=<Your client ID>
AZURE_CLIENT_SECRET=<Your client secret>
AZURE_TENANT_ID=<Your tenant ID>
# certificate provider:
CERT_THUMBPRINT=<Your certificate thumbprint>
CERT_PUBLIC_CERT_PATH=<Your certificate public cert path>
CERT_PEM_KEY_PATH=<Your certificate private key path>
# managed identity provider:
MSI_OBJECT_ID=<Your managed identity object ID>
MSI_CLIENT_ID=<Your managed identity client ID>
# user password provider:
USER_NAME=<Your user name>
USER_PASS=<Your user password>
USER_AUTH_ID=<Your user auth ID> # optional
```


## Development

As mentioned before, this project uses `uv` and `poe` to manage the development environment and tasks.

To see the tasks available, you can run:

```bash
poe
```

### Setup

Setup the project by syncing `uv`:

```bash
poe sync
```

This will install the dependencies, set up the virtual environment, and install the tools needed for development.

### Testing

This project uses [pytest](https://docs.pytest.org/en/latest/).

To test the project, simply run:

```bash
poe test
```

To test without E2E tests, you can run:

```bash
poe test --no-e2e
```

To run only E2E tests with eight workers:

```bash
poe test-e2e
```

### Continuous integration

The [Azure pipeline](.azuredevops/build.yml) uses the Python 3.10-3.14 matrix,
uv dependency caching, formatting, linting, optional type checking,
and test/documentation artifacts.
Azure matrix jobs run in parallel, with up to five jobs at a time.
Each trusted job runs unit tests with eight pytest workers, followed by E2E tests
with eight workers, allowing up to 40 E2E workers per pipeline run.
E2E-only pytest fixtures retry throttled Kusto requests with randomized exponential
backoff capped at 30 seconds, honoring a longer `Retry-After` delay when supplied.
Throttled requests are retried only when their bodies can be replayed, without
consuming the retry-attempt budget for other transient failures. Instead, each
request has a five-minute throttling retry window measured with a monotonic clock.
A retry is not started if its backoff or `Retry-After` delay would exhaust that window;
exhaustion is logged and the last throttling error is raised.
The window bounds retries, not an in-flight HTTP request; SDK request timeouts still apply.
Other transient HTTP and network failures are limited to five attempts, only for
queries and read-only management commands.
Ambiguous ingestion failures, permanent errors, and failed assertions are not retried.
These fixtures also cover E2E class setup but do not change unit tests or the
SDK's production behavior. Managed streaming requests bypass the E2E retry layer
so the SDK's three-attempt policy and queued-ingestion fallback remain in effect.
Local `poe test`, `poe test-e2e`, and direct `pytest` invocations all use the same
request-level retry window and retain pytest's normal cancellation and teardown behavior.
On the Ubuntu CI agents, the existing 25-minute timeout covers the entire E2E
invocation, including dependency synchronization. It terminates the process group
on expiry and may interrupt table cleanup.
Concurrent pipeline runs still share backend capacity.
The suites write separate JUnit reports under `test-results/`, published together.
Python versions are provisioned with `uv python install`, rather than the hosted
agent's Python tool cache.
The GitHub Actions build workflow has been removed, including its suggested-change PR reviews
and GitHub Pages deployment. The Azure documentation artifact alone does not deploy the site.

The Azure pipeline imports the `azure-kusto-python-e2e` variable group.
Authorize this pipeline to use the group in Azure DevOps Library > Pipeline permissions.
Configure these variables in the group:

- `TEST_DATABASE` and `ENGINE_CONNECTION_STRING` are required.
- Secret `TEST_BLOB` (a blob SAS URI for `dataset.csv`) enables blob-ingestion coverage.
- `APPLICATION_INSIGHTS_ENGINE_CONNECTION_STRING` enables Application Insights coverage;
  `APPLICATION_INSIGHTS_TEST_DATABASE` is required when that connection string is configured.

The YAML explicitly maps these group variables into the test process environment,
including variables marked secret. Missing required inputs fail with an error.
Missing optional inputs listed above generate warnings and may skip the related tests.

To override the principal used by the database-principals test, set `TEST_EXPECTED_PRINCIPAL_FQN`
as a non-secret group variable. [Azure Pipelines exposes non-secret variables as environment variables](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/variables?view=azure-devops#environment-variables)
without an explicit YAML mapping. When unset or empty, the test uses the authenticated principal
without a warning and still runs.

Trusted builds authenticate through the `kusto-connectors-arm-sc` service connection,
whose identity needs access to both the Kusto test database and the Application Insights resource.
Authorize the pipeline to use this service connection and configure its workload identity
federation in Azure DevOps.
Fork builds, if enabled in the Azure project, run `poe test --ci --no-e2e` without Azure login.
Project-level fork restrictions, same-repository PR approvals, and service-connection
approvals must be configured in Azure DevOps; the YAML does not enforce those policies.

### Style

This project uses [ruff](https://docs.astral.sh/ruff/) for linting and formatting.

Before commiting your changes, make sure the code is properly formatted, or the commit will be rejected.

```bash
    poe format # formats the code directly
    poe check-format # returns a diff of what needs to be formatted    
```

Also make sure to lint the code:

```bash
    poe lint
    
    # You can auto-fix some issues with:
    poe lint --fix
```

### Types

This project uses [basedpyright](https://docs.basedpyright.com/) for type checking.

To check the types, run:

```bash
poe types
```

The task reports only errors and exits successfully when there are no errors; warnings are non-blocking.
To include warnings, run `uv run basedpyright` directly.
The Azure pipeline currently treats type checking as optional, so even errors do not fail the overall job.

Note that we have a `baseline.json` file that is used to ignore old type errors, as we gradually add types to the codebase.

## PRs
We welcome contributions. In order to make the PR process efficient, please follow the below checklist:

* **There is an issue open concerning the code added** - (either bug or enhancement).
    Preferably there is an agreed upon approach in the issue.
* **PR comment explains the changes done** - (This should be a TL;DR; as the rest of it should be documented in the related issue).
* **PR is concise** - try and avoid make drastic changes in a single PR. Split it into multiple changes if possible. If you feel a major change is needed, it is ok, but make sure commit history is clear and one of the maintainers can comfortably review both the code and the logic behind the change. 
* **Please provide any related information needed to understand the change** - docs, guidelines, use-case, best practices and so on. Opinions are accepted, but have to be backed up.
* **Checks should pass** - these including linting with black and running tests.

# Code of Conduct
This project's code of conduct can be found in the
[CODE_OF_CONDUCT.md file](https://github.com/Azure/azure-sdk-for-python/blob/master/CODE_OF_CONDUCT.md)
(v1.4.0 of the http://contributor-covenant.org/ CoC).
