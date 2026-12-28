# Python SDK E2E coverage

- For every new SDK feature, assess E2E coverage. Add or extend a test for new service-observable behavior. If no meaningful in-scope E2E test is possible, record the specific blocker and alternative coverage or follow-up in the PR.
- Put query, management, and transport tests in [`azure-kusto-data/tests/test_e2e_data.py`](../azure-kusto-data/tests/test_e2e_data.py). Put queued, streaming, and managed ingestion tests in [`azure-kusto-ingest/tests/test_e2e_ingest.py`](../azure-kusto-ingest/tests/test_e2e_ingest.py). Keep new tests in these entry points so `poe test-e2e` selects them.
- Use the [`add-kusto-e2e-tests` skill](skills/add-kusto-e2e-tests/SKILL.md) for design and validation. Update the matching [`data`](../azure-kusto-data/tests/E2E-TESTS.yml) or [`ingest`](../azure-kusto-ingest/tests/E2E-TESTS.yml) coverage catalog in the same change.
