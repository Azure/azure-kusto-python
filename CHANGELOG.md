# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- Queued ingestion rewinds the stream before retrying a failed upload on another storage container. Previously the retry could upload an empty or truncated blob and report it as queued. Streams that cannot be rewound now raise `KustoBlobError` instead.

### Security
- Cluster URIs are now parsed strictly and canonicalized once, so trusted-endpoint validation, token acquisition, cloud metadata lookup and HTTP requests all use the same host. Surrounding whitespace is still trimmed. A data source is rejected with `KustoClientInvalidConnectionStringException` when it is an absolute URI with a scheme other than `http` or `https`; contains backslashes, control characters or user information; has whitespace or non-ASCII characters in the host; or has an invalid port. Connection strings are rejected when `KustoConnectionStringBuilder` is created; a data source assigned later is rejected when a client is created.
- Ingest clients validate the data source before endpoint auto-correction, so a malformed URI is rejected rather than rewritten into a valid one. This release of `azure-kusto-ingest` requires the matching `azure-kusto-data` release.

## [7.1.0] - 2026-12-18

### Changed
- Refreshed the lockfile to the latest dependency versions compatible with CPython 3.10 through 3.14. Both SDK packages still require Python 3.10 or later.
- `azure-kusto-ingest` 7.1.0 requires `azure-kusto-data>=7.1.0` so an ingest-only upgrade also gets the new security dependency minimum.

### Removed
- **Breaking platform change:** `azure-kusto-data` and `azure-kusto-ingest` 7.1.0 no longer support 32-bit Windows (x86) or Intel (x86_64) macOS Python. [Cryptography 49.0.0 dropped these platforms](https://cryptography.io/en/49.0.0/changelog/#v49-0-0), and the SDK needs 50.0.0 or later for security fixes. Move to x64 Python on Windows, native Apple Silicon Python on macOS, or another supported host before upgrading. See [platform migration](README.md#windows-x86-and-intel-macos).

### Fixed
- Preserved UTC nanosecond precision and conversion of out-of-range Kusto datetimes to `NaT` with pandas 3.

### Security
- Required `cryptography>=50.0.0` for [CVE-2026-69247](https://github.com/advisories/GHSA-g6cj-pr64-35w5), [CVE-2026-69248](https://github.com/advisories/GHSA-m2h6-j472-rp4c), and [CVE-2026-69249](https://github.com/advisories/GHSA-jwv3-5hgf-82ww). The lockfile resolves to 51.0.1. The last 32-bit Windows wheel, 48.0.1, does not include these fixes.

## [7.0.0] - 2026-12-17

### Added
- Added CPython 3.14 support. The SDK tests CPython 3.10, 3.11, 3.12, 3.13, and 3.14.

### Changed
- **Breaking:** `azure-kusto-data` and `azure-kusto-ingest` require Python 3.10 or later. [CPython 3.9 reached end of life on October 31, 2025](https://www.python.org/downloads/release/python-390/) and no longer receives security updates. The [Azure SDK for Python support policy](https://github.com/Azure/azure-sdk-for-python/blob/main/doc/python_version_support_policy.md#end-of-life-versions) ended Python 3.9 support on April 30, 2026. Upgrade Python before upgrading the SDK. Version 6.0.7 is the last Kusto SDK release that accepts Python 3.9.
- **32-bit Windows is not removed in 7.0.0.** The base packages and `azure-kusto-data[aio]` can still use `cryptography` 48.0.1 wheels. The optional `pandas` extra has no compatible 32-bit Windows wheel. See [platform compatibility](README.md#windows-x86-and-intel-macos).
- `azure-kusto-ingest` and the quick-start sample now require the 7.0.0 data SDK or later so upgrades pick up the new dependency minimums.

### Security
- Raised the patched minimums for aiohttp, certifi, cryptography, requests, urllib3, OpenTelemetry (quick-start), and pytest (development).
- Security fixes that require `cryptography` versions newer than 48.0.1 are not available on 32-bit Windows. Upgrade to 64-bit Python to use the patched wheels.

## [6.0.7] - 2026-12-17

### Added
- Added Microsoft Fabric Eventhouse information and an error handling guide to the README.

### Changed
- Allow newer Azure Storage Blob and Queue 12.x SDKs while retaining Storage API `2025-07-05` for Kusto-managed ingestion and status storage. Minimum SDK versions remain Blob `12.26.0` and Queue `12.13.0`; caller-owned blob access is unchanged.
- Aligned the standalone quick-start tracing and `tqdm` requirements with the workspace.

### Fixed
- URL-encoded the database and table names used by streaming ingestion.

### Security
- Updated HTTP, OpenTelemetry, and test dependencies without raising the SDK's Python 3.9 minimum. The data SDK now requires `urllib3>=2.6.3`, which requires OpenSSL 1.1.1 or later and conflicts with versions of boto3/botocore that require `urllib3<1.27` on Python 3.9.
- Updated the locked `cryptography` dependency without adding a constraint to the published SDK. Fixes that require newer dependency releases are not included in this release.

## [6.0.6] - 2026-11-26

### Added
- Expanded trusted Azure Monitor subdomains in public, US Government, and China clouds.
- Added trusted Fabric endpoints in US Government, Bleu, and Delos, and Azure Monitor hosts in Bleu, Delos, and GovSG while preserving existing hosts.

## [6.0.5] - 2026-11-24

### Added
- Added support for `.securitycenter.windows.us` endpoints in Azure US Government.

### Changed
- Expanded supported `ijson` versions from `~=3.4.0` to `>=3.4.0,<3.7.0`.

### Fixed
- Fixed trusted-endpoint validation for all authentication methods, including token and callback authentication, rejecting untrusted hosts before fetching cloud metadata or sending credentials.
- Fixed asynchronous endpoint validation blocking the event loop.

## [6.0.4] - 2026-05-06

### Changed
- Bumped dependencies: azure-identity ≥ 1.25.3 and msal ≥ 1.35.1 for sovereign cloud support.

## [6.0.3] - 2026-03-31

### Fixed
- Fixed `KustoApiError` crashing when no message is provided by defaulting to "Unknown Kusto service error".
- Updated `KustoApiError.__init__` `message` parameter type to `Optional[str]`.

### Changed
- Bumped dependencies: aiohttp 3.13.4, azure-core 1.39.0, cryptography 46.0.6, pygments 2.20.0, pyjwt 2.12.1, urllib3 2.6.3.

## [6.0.2] - 2026-02-19

### Fixed
- Fixed `dataframe_from_result_table` crashing with pandas 3.0 when a datetime column contains all null values.
- Removed legacy pandas 1.x code path in `parse_datetime` (minimum supported pandas is now 2.3.1).

## [6.0.1] - 2025-12-25

### Fixed
- Managed Streaming Should Handle Throttling Events Correctly
- Changed extra's name back to `aio`
- Fixed handling of datetime columns in old pandas versions.
- Fixed encoding error in `ingest_from_dataframe` when using csv data format.

## [6.0.0] - 2025-11-26

### Added
- Support Delos and Gov SG clouds

### Changed

- \[BREAKING\] Minimum supported Python version is now 3.9, to align with other Azure SDKs.
- The project's infrastructure has been updated:
  - `uv` is used to manage packages
  - `ruff` is used for linting and formatting
  - `basedpyright` is used for type checking
  - `poe` is used to manage tasks
  - `pdoc` is used to generate documentation

## [5.0.5] - 2025-07-20

### Added
- More endpoints supported by default.

## [5.0.4] - 2025-06-24

### Changed

- CloudSettings will now reuse the HTTP session from the query client for sync clients.

### Fixed

- CloudSettings now cached by authority (schema, host and port) instead of full URL

## [5.0.3] - 2025-05-04

### Fixed

- Fixed Ingest from dataframe
- Dependency issues
- Typing issues



## [5.0.2] - 2025-05-30

### Fixed

- Fixed bug in `ingest_from_dataframe` with some ingestion properties combinations.

## [5.0.1] - 2025-03-12

### Fixed

- Dependency issues

## [5.0.0] - 2025-03-10

### Changed
- [BREAKING] Dropped support for python version 3.7, as it is on EOL for over year.
- [BREAKING] Aligned the Connection String Builder keywords with the rest of the SDKs.
This means that some keywords were removed, and they will no longer be parsed as part of the Connection String.  
Building the Connection String using the builder method will still work as expected.  
The following keywords have been removed:
    - `msi_auth` / `msi_authentication`
    - `msi_params` / `msi_type`
    - `interactive_login`
    - `az_cli`
- [BREAKING] `ingest_from_dataframe` - Added `data_format` parameter. It can be None (default), 'json' or 'csv'.
  Based on how panda's csv serialization works, dynamic data will not be serialized correctly.
  By default, the data will be serialized as json to avoid this issue.
  However, that may break if a CSV mapping is used.
  Therefore, when passing the None value, the data will be json by default, or csv if a csv mapping is used.
  Also, it is possible to pass 'csv' or 'json' to force the serialization type.

## [4.6.3] - 2025-01-08

### Fixed
- Explicitly export members in `__init__.py` via `__all__`

## [4.6.2] - 2025-01-07

### Fixed
- Added `py.typed` markers
- Fixed semantic error handling

## [4.6.1] - 2024-09-30

### Added
- Support more kusto endpoints by default

### Fixed

- Better python errors when getting 401 and other http errors

## [4.5.1] - 2024-06-19

### Fixed

- Fixed bug in `dataframe_from_result_table` with some command results.

## [4.5.0] - 2024-06-18

### Added

- `dataframe_from_result_table` now accepts optional converters for specific columns or types.

### Fixed

- Compatibility with numpy 2.0

## [4.4.1] - 2024-05-06

### Fixed

- Fixed bug in ManagedIdentity close method
- Fixed bug in IngestionResult repr

## [4.4.0] - 2024-04-08

### Added

- Streaming ingestion from blob

### Fixed

- Managed streaming fallback to queued
- Fixed token providers not being closed properly
- Internal test fixes
- Pandas support the new string type, if available
- Removed test folders from wheel

### Changed

- Changed binary files data format compression to false

## [4.3.1] - 2023-12-18

### Fixed

- Pandas now correctly parses all dates

## [4.3.0] - 2023-12-12

### Added

- Added smart retry ability for queued ingestion.
- Support new playfab domain
- Added no-authenticaion option

### Fixed

- Santaize secrets from blob urls
- Correctly handle closing of token providers in async (NOTE: now using async providers in sync clients will correctly
  raise an exception)
- Fixed proxy not passing correctly in some cases
- Fixed exception handling in web requests
- Internal fixes for environment variables
- Fixed documentation on E2E tests, and made it possible to test on a clean cluster

## [4.2.0] - 2023-05-18

### Added

- Added Initial Catalog (Default Database) parameter to ConnectionStringBuilder
- Added callback parameter to device code
- Added method to manually set the cache for CloudSettings

### Changed

- Urls with one item after the path (i.e https://test.com/abc) will now be treated as cluster and initial catalog (ie.
  the cluster is "https://test.com" and the initial catalog is "abc").
    - This is to align our behaviour with the .NET SDK

### Fixed

- Some edge cases in url parsing
- IgnoreFirstRecord now works properly
- Internal code improvement for telemetry

## [4.1.4] - 2023-04-16

### Fixed

- Unicode headers are now espaced using '?', to align with the service

## [4.1.3] - 2023-03-26

### Added

- Add new trident endpoint support

### Security

- Redirects are no longer allowed

## [4.1.2] - 2023-02-22

### Fixed

- Fixed resource parsing to be inline with other SDKs
- More resources are properly closed
- Internal testing fixes

## [4.1.1] - 2023-02-12

### Fixed

- Fixed context not awaited in traces, caused warning
- Fixed setup.py file, #453

## [4.1.0] - 2023-02-09

### Added

- Tracing support for the SDK
- Use opentelemetry to trace the flow of operations when querying or ingesting
- Add support for a TokenProvider to authenticate access.
- KustoConnectionStringBuilder.with_token_provider() /KustoConnectionStringBuilder.with_async_token_provider()

### Fixed

- Use proper np types instead of strings, fixes #447
- samples file was cut short
- Send http headers under the new unified format

### Changed

- Adding Microsoft SECURITY.MD

## [4.0.2] - 2022-12-15

### Added

- Add trident endpoint support

### Fixed

- Added more serialization options for "msi authentication" and "msi params" correctly
- Make error parsing less restrictive to support more errors

## [4.0.1] - 2022-11-30

### Added

- Added flag to handle nullable bools in pandas, fixes #436.

### Fixed

- Fixed source release not including a file.

## [4.0.0] - 2022-11-23

### Added

- [BREAKING] Trusted endpoints validation - by default, kusto will only connect to known endpoints.
- Added closability to the clients
- Make numpy dependency optional by @spektom
- Sample app improvements by @ronmonetaMicro
- Added Ignorefirstrecord ingestion property
- Fixed AttributeError when unpickling HTTPAdapterWithSocketOptions.
- Enum serialization fix
- Internal and testing improvements by @enmoed

### Changed

- Use "organizations" as the default tenant to support more cases

## [3.1.3] - 2022-06-08

### Added

- Allow passing service url with port
- Expanded mappings to support all options for all data formats

### Fixed

- Use "organizations" as the default tenant to support more cases

### Changed

- Docs improvements by @nerd2ninja in #393
