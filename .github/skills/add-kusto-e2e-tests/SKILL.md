---
name: add-kusto-e2e-tests
description: Add or update Python Kusto SDK end-to-end coverage. Use when implementing a service-observable feature, fixing an E2E regression, or changing the query, management, transport, or ingestion E2E suites.
---

# Add Python Kusto SDK E2E tests

## Select the contract and file

1. State the observable contract and the regression that should fail the test. Exercise the actual SDK API and relevant service boundary. For test-only work, check that the Python SDK already supports the contract; do not simulate missing behavior and label it parity. For a feature PR, test the implemented behavior.
2. Use [`test_e2e_data.py`](../../../azure-kusto-data/tests/test_e2e_data.py) for query, management, and transport. Use [`test_e2e_ingest.py`](../../../azure-kusto-ingest/tests/test_e2e_ingest.py) for queued, direct streaming, and managed ingestion. [`pyproject.toml`](../../../pyproject.toml) selects those files for `poe test-e2e` and excludes them from `poe test --no-e2e`. Do not put live tests in the separate E2E retry unit-test module.
3. Use a real service when the assertion depends on Kusto behavior. A loopback listener is appropriate for a transport contract such as observing `CONNECT`; it does not prove upstream forwarding or service success. If meaningful E2E coverage is not feasible, record the blocker and alternative coverage or follow-up in the PR.

## Design and implement

- Read the neighboring tests and fixtures first. Prefer the lightest fixture that exercises the contract. A query against an inline data set does not need a provisioned table. Reuse fixture policies and schema-cache setup for streaming ingestion. Use isolated resource names and guarantee cleanup on assertion or setup failure.
- Use deterministic inputs and parametrize equivalent cases. Use a control or boundary that distinguishes the correct result from the likely regression. Check the actual result rows or stable service error type, not just that a call returned. For routing tests, assert routing separately from eventual delivery; a `QUEUED` response is not proof of delivery.
- Check the actual client being invoked, not the pytest variant label. Some `[ManagedStreaming]` variants use the direct streaming client. Do not claim streaming-disabled fallback or V2 coverage unless the Python contract under test implements it.
- Reuse bounded polling for eventual results. Read [`conftest.py`](../../../conftest.py) and [`e2e_retry.py`](../../../e2e_retry.py) before changing retry behavior. Do not add blanket retries around tests or ambiguous writes, retry permanent failures, or bypass the SDK's own managed-ingestion retry and fallback path. Keep transport fixtures local and use certificate verification for HTTPS.
- Use the configuration in [`CONTRIBUTING.md`](../../../CONTRIBUTING.md) and [the Azure pipeline YAML](../../../.azuredevops/build.yml). Document conditions for optional coverage; never embed cluster or identity values, tokens, or SAS URIs.

## Update the coverage catalog

Update [`azure-kusto-data/tests/E2E-TESTS.yml`](../../../azure-kusto-data/tests/E2E-TESTS.yml) or [`azure-kusto-ingest/tests/E2E-TESTS.yml`](../../../azure-kusto-ingest/tests/E2E-TESTS.yml) in the same change. The tests are authoritative for current checks. The catalogs are authoritative for what has been inventoried, not for whether a particular CI run passed.

- Use the base repository-relative pytest node ID as the key. `variants` maps exact suffixes (without brackets) to variant-specific checks, configuration, or introduction metadata. Use `{}` for a non-parametrized test. A variant inherits the base entry; extra checks and setup supplement it, and an `introduced` override replaces base provenance when the variant was added later.
- Use `kind: live-service`, `loopback`, or `harness` according to what the assertions exercise. Record required and optional environment-variable names under `config`, along with setup or skip conditions that matter to coverage. Do not copy entire fixtures.
- Record the introducing commit date and a reachable PR or commit URL. Use `why_basis: recorded` for a stated rationale, `inferred` when the test only supports an inference, or `unknown` with a null reason when the evidence is insufficient. Use nulls for an unverified date or source. Preserve introduction metadata on edits and renames; remove entries for removed tests. Fill provenance for new tests before the PR is ready for review.

```yaml
schema_version: 1
tests:
  azure-kusto-data/tests/test_e2e_data.py::test_new_query_option:
    description: Verify the new query option through the SDK.
    kind: live-service
    checks:
      - The option changes the returned rows; the default response is the control.
    config:
      required_env: [ENGINE_CONNECTION_STRING, TEST_DATABASE]
    variants: {}
    introduced:
      date: "YYYY-MM-DD"
      source: "<introducing PR or commit URL>"
      why: Add coverage for the new service-observable option.
      why_basis: recorded
```

## Validate and hand off

1. From a synced environment, use `pytest -n0 --collect-only -q` with the two E2E file paths to confirm selection and exact node IDs without live credentials. Compare the expanded catalogs to collection. Run the targeted cases where prerequisites are available, and run `poe test-e2e` against an authorized configuration.
2. When publishing is authorized, validate the published revision in the trusted Azure DevOps matrix. Check the source revision, job results, and the changed cases in the published test results; a credentials-free fork check is not E2E evidence. Investigate failures from the logs. Fix regressions in scope, not unrelated baseline or infrastructure failures, and confirm whether a run already exists before requeuing.
3. When Copilot Max is requested, request it after E2E passes for that revision. Verify the review completed, judge findings against the tests and run results, and reply substantively and resolve handled threads. Push a scoped fix only when needed, then repeat validation for the new revision. Do not confuse green checks or resolved bot feedback with required human approval.
