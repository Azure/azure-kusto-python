# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License
"""Trusted-endpoint validation must be enforced for every authentication method.

Token-based and callback-based authentication used to bypass validation entirely, which let a
connection string send its Authorization header to an arbitrary host.
"""

import asyncio
import threading
from typing import cast
from unittest.mock import patch

import pytest
import requests
from urllib3 import PoolManager
from urllib3.util import Url
from yarl import URL

from azure.kusto.data import KustoClient, KustoConnectionStringBuilder
from azure.kusto.data._cloud_settings import CloudSettings
from azure.kusto.data._cluster_uri import normalize_cluster_uri, parse_cluster_uri
from azure.kusto.data.aio import KustoClient as AsyncKustoClient
from azure.kusto.data.exceptions import KustoClientInvalidConnectionStringException, KustoNetworkError
from azure.kusto.data.kusto_trusted_endpoints import MatchRule, well_known_kusto_endpoints

UNTRUSTED_HOST = "https://kusto.attacker.example.com"
TRUSTED_HOST = "https://somecluster.kusto.windows.net"
TOKEN = "a token that must never leave the machine"


def _bypassing_auth_kcsbs(cluster: str):
    """Connection strings whose token providers do not derive from CloudInfoTokenProvider."""
    return {
        "user_token": KustoConnectionStringBuilder.with_aad_user_token_authentication(cluster, TOKEN),
        "application_token": KustoConnectionStringBuilder.with_aad_application_token_authentication(cluster, TOKEN),
        "token_provider": KustoConnectionStringBuilder.with_token_provider(cluster, lambda: TOKEN),
        "async_token_provider": KustoConnectionStringBuilder.with_async_token_provider(cluster, lambda: asyncio.sleep(0, result=TOKEN)),
    }


@pytest.fixture(params=["user_token", "application_token", "token_provider", "async_token_provider"])
def bypassing_auth_name(request):
    return request.param


class TestEndpointValidation:
    def test_untrusted_host_is_rejected_for_token_based_auth(self, bypassing_auth_name):
        kcsb = _bypassing_auth_kcsbs(UNTRUSTED_HOST)[bypassing_auth_name]
        with KustoClient(kcsb) as client:
            with pytest.raises(KustoClientInvalidConnectionStringException):
                client.execute_query("PythonTest", "Deft")

    def test_untrusted_host_is_rejected_before_any_network_call(self, bypassing_auth_name):
        """Validation must not contact the untrusted host, otherwise it is an SSRF primitive."""
        kcsb = _bypassing_auth_kcsbs(UNTRUSTED_HOST)[bypassing_auth_name]
        with patch("requests.get") as mock_get, patch("requests.Session.get") as mock_session_get, patch("requests.Session.post") as mock_post:
            with KustoClient(kcsb) as client:
                with pytest.raises(KustoClientInvalidConnectionStringException):
                    client.execute_query("PythonTest", "Deft")
            assert not mock_get.called
            assert not mock_session_get.called
            assert not mock_post.called

    def test_explicitly_trusted_host_needs_no_cloud_metadata(self):
        """Hosts trusted via add_trusted_hosts must not require the metadata endpoint."""
        try:
            well_known_kusto_endpoints.add_trusted_hosts([MatchRule("somecluster.kusto.windows.net", True)], False)
            resolved = []

            def resolver():
                resolved.append(True)
                return "https://login.microsoftonline.com"

            well_known_kusto_endpoints.validate_trusted_endpoint(TRUSTED_HOST, resolver)
            assert not resolved
        finally:
            well_known_kusto_endpoints.add_trusted_hosts(None, True)

    @pytest.mark.asyncio
    async def test_async_validation_does_not_block_event_loop(self):
        client = AsyncKustoClient(_bypassing_auth_kcsbs(TRUSTED_HOST)["user_token"])
        resolver_started = threading.Event()
        release_resolver = threading.Event()

        def resolve_cloud_info(*args, **kwargs):
            resolver_started.set()
            release_resolver.wait(timeout=5)
            return type("CloudInfo", (), {"login_endpoint": "https://login.microsoftonline.com"})()

        try:
            with patch("azure.kusto.data.client_base.CloudSettings.get_cloud_info_for_cluster", side_effect=resolve_cloud_info):
                validation = asyncio.create_task(client.validate_endpoint_async())
                await asyncio.wait_for(asyncio.to_thread(resolver_started.wait), timeout=1)
                await asyncio.sleep(0)
                assert not validation.done()
                release_resolver.set()
                await asyncio.wait_for(validation, timeout=1)
        finally:
            release_resolver.set()
            await client.close()

    def test_login_endpoint_resolved_only_for_allow_listed_hosts(self):
        resolved = []

        def resolver():
            resolved.append(True)
            return "https://login.microsoftonline.com"

        well_known_kusto_endpoints.validate_trusted_endpoint(TRUSTED_HOST, resolver)
        assert resolved

        resolved.clear()
        with pytest.raises(KustoClientInvalidConnectionStringException):
            well_known_kusto_endpoints.validate_trusted_endpoint(UNTRUSTED_HOST, resolver)
        assert not resolved

    def test_plain_string_login_endpoint_still_supported(self):
        well_known_kusto_endpoints.validate_trusted_endpoint(TRUSTED_HOST, "https://login.microsoftonline.com")
        with pytest.raises(KustoClientInvalidConnectionStringException):
            well_known_kusto_endpoints.validate_trusted_endpoint(UNTRUSTED_HOST, "https://login.microsoftonline.com")


# urllib.parse and urllib3 (used by requests) disagree on where these authorities end, so each one used to pass
# trusted-endpoint validation for a Kusto host while the request (and its token) went to kusto.attacker.example.com.
PARSER_DIFFERENTIAL_URIS = [
    "https://kusto.attacker.example.com\\@somecluster.kusto.windows.net",
    "https://kusto.attacker.example.com:8443\\@somecluster.kusto.windows.net:8443",
    "https://kusto.attacker.example.com:8443\\@127.0.0.1:1",
    "https://kusto.attacker.example.com\\.kusto.windows.net",
    "https://kusto.attacker.example.com\\.kusto.windows.net/db",
]

MALFORMED_AUTHORITIES = [
    "https://[::1",
    "https://[not-an-ip]",
    "https://somecluster.kusto.windows.net\t/db",
]

TRIMMABLE_WHITESPACE_URIS = ["https://somecluster.kusto.windows.net\n"]

MALFORMED_URIS = (
    PARSER_DIFFERENTIAL_URIS
    + MALFORMED_AUTHORITIES
    + [
        "https://[::1]extra",
        "https:",
        "https://",
        "https:/somecluster.kusto.windows.net",
        "HTTP:somecluster.kusto.windows.net",
        "https://user:password@somecluster.kusto.windows.net",
        "//user:password@somecluster.kusto.windows.net",
        "user:password@somecluster.kusto.windows.net",
        "https://kusto.attacker.example.com@somecluster.kusto.windows.net",
        "https://somecluster.kusto.windows.net\t.attacker.example.com",
        "https://somecluster.kusto.windows.net:notaport",
        "https://somecluster.kusto.windows.net:",
        # requests drops ":0" and would connect to 443, while aiohttp would use port 0.
        "https://somecluster.kusto.windows.net:0",
        "https://somecluster.kusto.windows.net /db",
        "https://somecluster.kusto.wíndows.net/db",
        "https://[::1]:notaport]",
        "https://somecluster．kusto.windows.net",
        "ftp://somecluster.kusto.windows.net",
    ]
)


class _RecordingCredential:
    def __init__(self):
        self.scopes = []

    def get_token(self, *scopes, **kwargs):
        self.scopes.extend(scopes)
        raise AssertionError("A token must not be requested for a malformed cluster URI")


class TestMalformedClusterUri:
    @pytest.mark.parametrize("cluster", MALFORMED_URIS)
    def test_rejected_before_any_network_call_or_token_request(self, cluster, bypassing_auth_name):
        callback_calls = []
        kcsbs = _bypassing_auth_kcsbs(TRUSTED_HOST)
        kcsbs["token_provider"] = KustoConnectionStringBuilder.with_token_provider(TRUSTED_HOST, lambda: callback_calls.append(True) or TOKEN)
        kcsb = kcsbs[bypassing_auth_name]
        kcsb["Data Source"] = cluster
        with patch("requests.get") as mock_get, patch("requests.Session.get") as mock_session_get, patch("requests.Session.post") as mock_post:
            with pytest.raises(KustoClientInvalidConnectionStringException):
                KustoClient(kcsb)
            assert not mock_get.called
            assert not mock_session_get.called
            assert not mock_post.called
        assert not callback_calls

    @pytest.mark.parametrize("cluster", PARSER_DIFFERENTIAL_URIS)
    def test_cloud_info_token_credential_never_requests_a_scope(self, cluster):
        credential = _RecordingCredential()
        kcsb = KustoConnectionStringBuilder.with_azure_token_credential(TRUSTED_HOST, credential)
        kcsb["Data Source"] = cluster
        with patch("requests.get") as mock_get, patch("requests.Session.get") as mock_session_get, patch("requests.Session.post") as mock_post:
            with pytest.raises(KustoClientInvalidConnectionStringException):
                KustoClient(kcsb)
            assert not (mock_get.called or mock_session_get.called or mock_post.called)
        assert not credential.scopes

    @pytest.mark.parametrize("cluster", PARSER_DIFFERENTIAL_URIS)
    def test_rejected_by_async_client(self, cluster):
        kcsb = KustoConnectionStringBuilder.with_aad_user_token_authentication(TRUSTED_HOST, TOKEN)
        kcsb["Data Source"] = cluster
        with pytest.raises(KustoClientInvalidConnectionStringException):
            AsyncKustoClient(kcsb)

    @pytest.mark.parametrize("cluster", [*MALFORMED_URIS, *TRIMMABLE_WHITESPACE_URIS])
    def test_rejected_by_direct_validation(self, cluster):
        with pytest.raises(KustoClientInvalidConnectionStringException):
            well_known_kusto_endpoints.validate_trusted_endpoint(cluster, "https://login.microsoftonline.com")

    @pytest.mark.parametrize("cluster", [PARSER_DIFFERENTIAL_URIS[0], *MALFORMED_AUTHORITIES, *TRIMMABLE_WHITESPACE_URIS])
    def test_rejected_by_cloud_metadata_lookup(self, cluster):
        with patch("requests.get") as mock_get:
            with pytest.raises(KustoClientInvalidConnectionStringException):
                CloudSettings.get_cloud_info_for_cluster(cluster)
            assert not mock_get.called

    @pytest.mark.parametrize("cluster", MALFORMED_AUTHORITIES)
    def test_builder_rejects_malformed_authority_before_extracting_database(self, cluster):
        with pytest.raises(KustoClientInvalidConnectionStringException):
            KustoConnectionStringBuilder(cluster)

    @pytest.mark.parametrize("transport_host, transport_port", [("other.example", 8443), ("somecluster.kusto.windows.net", 443)])
    def test_transport_authority_must_match(self, transport_host, transport_port):
        with patch("azure.kusto.data._cluster_uri.parse_url", return_value=Url(host=transport_host, port=transport_port)):
            with pytest.raises(KustoClientInvalidConnectionStringException, match="unambiguously"):
                parse_cluster_uri(TRUSTED_HOST + ":8443")

    @pytest.mark.parametrize("cluster", ["https://", "https:/somecluster.kusto.windows.net"])
    def test_client_rejects_missing_authority_from_connection_string(self, cluster):
        with pytest.raises(KustoClientInvalidConnectionStringException):
            KustoClient(cluster)

    @pytest.mark.parametrize("data_source_prefix", ["", "Data Source="])
    @pytest.mark.parametrize("password", ["fake-password", "fake-password=value"])
    def test_error_does_not_echo_userinfo(self, data_source_prefix, password):
        connection_string = f"{data_source_prefix}https://user:{password}@somecluster.kusto.windows.net"
        with pytest.raises(KustoClientInvalidConnectionStringException, match="user information") as error:
            KustoConnectionStringBuilder(connection_string)
        assert "fake-password" not in str(error.value)

    def test_equals_in_raw_uri_is_not_a_connection_string_keyword(self):
        kcsb = KustoConnectionStringBuilder(TRUSTED_HOST + "/db?option=value")
        assert kcsb.initial_catalog == "db"

    @pytest.mark.parametrize("database", ["Sales Reports", "Salés"])
    def test_database_path_may_contain_spaces_and_non_ascii(self, database):
        kcsb = KustoConnectionStringBuilder(f"{TRUSTED_HOST}/{database}")
        assert (kcsb.data_source, kcsb.initial_catalog) == (TRUSTED_HOST, database)
        assert normalize_cluster_uri(f"{TRUSTED_HOST}/a/{database}") == f"{TRUSTED_HOST}/a/{database}"

    @pytest.mark.parametrize("prefix", ["", "Data Source="])
    @pytest.mark.parametrize("password_start", ["=", "x", "", "1"])
    @pytest.mark.parametrize("remainder", ["fake-password", "x;fake-password;y", "fake-password=y", "Fed=fake-password", "SendX5c=fake-password"])
    def test_password_split_by_semicolon_is_not_echoed(self, prefix, password_start, remainder):
        connection_string = f"{prefix}https://user:{password_start};{remainder}@somecluster.kusto.windows.net"
        with pytest.raises((KeyError, KustoClientInvalidConnectionStringException)) as error:
            KustoConnectionStringBuilder(connection_string)
        assert "fake-password" not in str(error.value)
        assert error.value.__context__ is None

    @pytest.mark.parametrize(
        "connection_string",
        [
            "https://user:=;User ID=fake-password@somecluster.kusto.windows.net",
            "https://user:x;User ID=fake-password@somecluster.kusto.windows.net",
            "https://user:;User ID=fake-password@somecluster.kusto.windows.net",
            "https://user=fake-password;User ID=x@somecluster.kusto.windows.net",
            "https:user=fake-password;User ID=x@somecluster.kusto.windows.net",
            "https://user:0;User ID=fake-password@somecluster.kusto.windows.net",
        ],
    )
    def test_password_split_before_string_keyword_is_rejected_at_the_uri(self, connection_string):
        with pytest.raises(KustoClientInvalidConnectionStringException) as error:
            KustoConnectionStringBuilder(connection_string)
        assert "fake-password" not in str(error.value)

    @pytest.mark.parametrize("cluster", [*MALFORMED_URIS, "https://user:fake-password@example.com＠other.example"])
    def test_parser_errors_are_not_chained(self, cluster):
        with pytest.raises(KustoClientInvalidConnectionStringException) as error:
            parse_cluster_uri(cluster)
        assert error.value.__context__ is None

    def test_unknown_keyword_without_user_information_is_still_named(self):
        with pytest.raises(KeyError, match="Typo"):
            KustoConnectionStringBuilder(TRUSTED_HOST + ";AAD User ID=user@example.com;Typo=value")

    @pytest.mark.parametrize("whitespace", ["\n", "\r", "\t"])
    @pytest.mark.parametrize("construction", ["raw", "connection_string", "assignment"])
    def test_data_source_trims_surrounding_whitespace(self, whitespace, construction):
        data_source = f"{whitespace}{TRUSTED_HOST}/db{whitespace}"
        if construction == "raw":
            kcsb = KustoConnectionStringBuilder(data_source)
        elif construction == "connection_string":
            kcsb = KustoConnectionStringBuilder("Data Source=" + data_source)
        else:
            kcsb = KustoConnectionStringBuilder(TRUSTED_HOST)
            kcsb["Data Source"] = data_source

        expected_data_source = TRUSTED_HOST + "/db" if construction == "assignment" else TRUSTED_HOST
        assert kcsb.data_source == expected_data_source
        if construction != "assignment":
            assert kcsb.initial_catalog == "db"

    @pytest.mark.parametrize(
        "cluster, expected_cluster, expected_kusto_uri",
        [
            ("https://SomeCluster.Kusto.Windows.Net", "https://somecluster.kusto.windows.net/", "https://somecluster.kusto.windows.net"),
            ("https://somecluster.kusto.windows.net:443", "https://somecluster.kusto.windows.net:443/", "https://somecluster.kusto.windows.net:443"),
            ("https://somecluster.kusto.windows.net/Test/Test2", "https://somecluster.kusto.windows.net/Test/Test2/", "https://somecluster.kusto.windows.net"),
            ("http://[::1]:8080", "http://[::1]:8080/", "http://[::1]:8080"),
            ("https://[FE80::1%EnP0S3]:8080/db", "https://[fe80::1%EnP0S3]:8080/", "https://[fe80::1%EnP0S3]:8080"),
            ("https://[fe80::1%25EnP0S3]:8080", "https://[fe80::1%EnP0S3]:8080/", "https://[fe80::1%EnP0S3]:8080"),
            ("https://[fe80::1%25]:8080", "https://[fe80::1%25]:8080/", "https://[fe80::1%25]:8080"),
            ("https://[fe80::1%2525]:8080", "https://[fe80::1%25]:8080/", "https://[fe80::1%25]:8080"),
        ],
    )
    def test_valid_uris_are_canonicalized_consistently(self, cluster, expected_cluster, expected_kusto_uri):
        client = KustoClient(_bypassing_auth_kcsbs(cluster)["user_token"])
        assert client._kusto_cluster == expected_cluster
        assert client._query_endpoint == expected_cluster + "v2/rest/query"
        assert client._aad_helper.kusto_uri == expected_kusto_uri
        assert CloudSettings._normalize_uri(client._kusto_cluster) == expected_kusto_uri

    def test_bare_hostname_still_validated(self):
        well_known_kusto_endpoints.validate_trusted_endpoint("somecluster.kusto.windows.net", "https://login.microsoftonline.com")
        with pytest.raises(KustoClientInvalidConnectionStringException):
            well_known_kusto_endpoints.validate_trusted_endpoint("kusto.attacker.example.com", "https://login.microsoftonline.com")

    @pytest.mark.parametrize("endpoint", ["localhost", "127.0.0.1", "::1", "[::1]"])
    def test_bare_loopback_hostname_still_trusted(self, endpoint):
        well_known_kusto_endpoints.validate_trusted_endpoint(endpoint, "https://login.microsoftonline.com")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cluster, expected_host, expected_port",
        [
            ("https://SomeCluster.Kusto.Windows.Net/db", "somecluster.kusto.windows.net", 443),
            ("https://[FE80::1%EnP0S3]:8080/db", "fe80::1%EnP0S3", 8080),
            ("https://[FE80::1%25EnP0S3]:8080/db", "fe80::1%EnP0S3", 8080),
        ],
    )
    async def test_async_transport_uses_canonical_authority(self, cluster, expected_host, expected_port):
        stop_before_connecting = RuntimeError("No socket is needed for this test")
        async with AsyncKustoClient(cluster) as client:
            with patch("aiohttp.TCPConnector.connect", side_effect=stop_before_connecting) as connect:
                with pytest.raises(KustoNetworkError) as error:
                    await client.execute_query("db", "print 1")
        assert error.value.__cause__ is stop_before_connecting
        connect.assert_awaited_once()
        request = connect.call_args.args[0]
        assert (request.url.raw_host, request.url.port) == (expected_host, expected_port)
        assert request.url.path == "/v2/rest/query"

    @pytest.mark.parametrize("scope", ["EnP0S3", "1", "12", "25"])
    @pytest.mark.parametrize("delimiter", ["%", "%25"])
    def test_scoped_ipv6_reaches_both_transports_identically(self, scope, delimiter):
        cluster = normalize_cluster_uri(f"https://[fe80::1{delimiter}{scope}]:8080")
        sync_host = PoolManager().connection_from_url(cast(str, requests.Request("GET", cluster).prepare().url)).host
        async_host = URL(cluster).raw_host
        assert sync_host == async_host == f"fe80::1%{scope}"

    @pytest.mark.parametrize("delimiter", ["%", "%25"])
    def test_scope_that_decodes_as_percent_escape_is_rejected(self, delimiter):
        with pytest.raises(KustoClientInvalidConnectionStringException, match="unambiguously"):
            parse_cluster_uri(f"https://[fe80::1{delimiter}41]:8080")
