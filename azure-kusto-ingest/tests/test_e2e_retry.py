# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License
import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from io import BytesIO
from unittest.mock import AsyncMock, Mock, patch, sentinel

import pytest
import responses
from aioresponses import aioresponses
from requests import Response

from azure.kusto.data import ClientRequestProperties, KustoClient
from azure.kusto.data.aio import KustoClient as AsyncKustoClient
from azure.kusto.data.client_base import ExecuteRequestParams
from azure.kusto.data.exceptions import KustoApiError, KustoNetworkError, KustoServiceError, KustoThrottlingError
from azure.kusto.ingest import IngestionProperties, ManagedStreamingIngestClient
from e2e_retry import retry_request, retry_request_async


@pytest.fixture(autouse=True)
def retry_sleeps():
    with patch("time.sleep") as sync_sleep, patch("asyncio.sleep", new_callable=AsyncMock) as async_sleep:
        yield sync_sleep, async_sleep


@pytest.fixture
def retry_clock(monkeypatch, retry_sleeps):
    clock = Mock(return_value=0.0)

    def advance(seconds):
        clock.return_value += seconds

    monkeypatch.setattr("e2e_retry.monotonic", clock)
    monkeypatch.setattr("e2e_retry._THROTTLE_RETRY_WINDOW_SECONDS", 10)
    retry_sleeps[0].side_effect = advance
    retry_sleeps[1].side_effect = advance
    return clock


def make_request(query="table | count", stream=None):
    with KustoClient("https://dummy.kusto.windows.net") as client:
        return ExecuteRequestParams(
            stream,
            {"csl": query} if stream is None else None,
            {},
            "test;",
            ClientRequestProperties(),
            timedelta(seconds=1),
            timedelta(seconds=1),
            timedelta(0),
            client.client_details,
        )


def make_error(status, headers=None):
    response = Response()
    response.status_code = status
    response.headers.update(headers or {})
    if status == 429:
        return KustoThrottlingError("Throttled", response)
    return KustoServiceError("Request failed", response)


@pytest.mark.parametrize("status", [429, 503])
def test_retry_transient_query(status, caplog):
    operation = Mock(side_effect=[make_error(status), "ok"])

    assert retry_request(make_request(), operation) == "ok"

    assert operation.call_count == 2
    assert "attempt 2 in" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 503])
async def test_retry_transient_query_async(status):
    operation = AsyncMock(side_effect=[make_error(status), "ok"])

    assert await retry_request_async(make_request(), operation) == "ok"

    assert operation.await_count == 2


@pytest.mark.asyncio
async def test_async_client_throttling_response_respects_retry_after(retry_sleeps, aiohttp_mock_response):
    endpoint = "https://dummy.kusto.windows.net/v1/rest/mgmt"
    with aioresponses() as responses:
        responses.post(endpoint, status=429, payload={}, headers={"Retry-After": "60"}, response_class=aiohttp_mock_response)
        responses.post(
            endpoint,
            payload={"Tables": [{"TableName": "Table_0", "Columns": [{"ColumnName": "TableName", "DataType": "String"}], "Rows": []}]},
            response_class=aiohttp_mock_response,
        )
        async with AsyncKustoClient("https://dummy.kusto.windows.net") as client:
            await retry_request_async(make_request(".show tables"), lambda: client.execute_mgmt("db", ".show tables"))

        assert sum(len(calls) for calls in responses.requests.values()) == 2
        assert retry_sleeps[1].await_args.args[0] == 60


def test_retry_exhaustion_preserves_failure_and_exponential_delays(retry_sleeps):
    error = make_error(503)
    operation = Mock(side_effect=error)
    with patch("random.uniform", side_effect=lambda low, high: high):
        with pytest.raises(KustoServiceError) as raised:
            retry_request(make_request(), operation)

    assert raised.value is error
    assert operation.call_count == 5
    assert [call.args[0] for call in retry_sleeps[0].call_args_list] == [1, 2, 4, 8]


@pytest.mark.parametrize("query", ["table | count", ".ingest inline into table t <| 1"])
def test_throttling_retries_beyond_transient_attempt_limit(query, retry_sleeps):
    operation = Mock(side_effect=[make_error(429)] * 7 + ["ok"])

    with patch("random.uniform", side_effect=lambda low, high: high):
        assert retry_request(make_request(query), operation) == "ok"

    assert operation.call_count == 8
    assert [call.args[0] for call in retry_sleeps[0].call_args_list] == [1, 2, 4, 8, 16, 30, 30]


@pytest.mark.asyncio
async def test_throttling_retries_beyond_transient_attempt_limit_async(retry_sleeps):
    operation = AsyncMock(side_effect=[make_error(429)] * 7 + ["ok"])

    with patch("random.uniform", side_effect=lambda low, high: high):
        assert await retry_request_async(make_request(".ingest inline into table t <| 1"), operation) == "ok"

    assert operation.await_count == 8
    assert [call.args[0] for call in retry_sleeps[1].await_args_list] == [1, 2, 4, 8, 16, 30, 30]


def test_throttling_retry_window_preserves_failure(retry_clock, retry_sleeps, caplog):
    error = make_error(429)
    operation = Mock(side_effect=[error] * 5 + ["ok"])

    with patch("random.uniform", side_effect=lambda low, high: high):
        with pytest.raises(KustoThrottlingError) as raised:
            retry_request(make_request(), operation)

    assert raised.value is error
    assert operation.call_count == 4
    assert [call.args[0] for call in retry_sleeps[0].call_args_list] == [1, 2, 4]
    assert "retry window" in caplog.text


@pytest.mark.asyncio
async def test_throttling_retry_window_preserves_failure_async(retry_clock, retry_sleeps):
    error = make_error(429)
    operation = AsyncMock(side_effect=[error] * 5 + ["ok"])

    with patch("random.uniform", side_effect=lambda low, high: high):
        with pytest.raises(KustoThrottlingError) as raised:
            await retry_request_async(make_request(), operation)

    assert raised.value is error
    assert operation.await_count == 4
    assert [call.args[0] for call in retry_sleeps[1].await_args_list] == [1, 2, 4]


@pytest.mark.parametrize("retry_after", [10, 60])
def test_retry_after_cannot_exceed_throttling_retry_window(retry_after, retry_clock, retry_sleeps):
    error = make_error(429, {"Retry-After": str(retry_after)})
    operation = Mock(side_effect=[error, "ok"])

    with pytest.raises(KustoThrottlingError) as raised:
        retry_request(make_request(), operation)

    assert raised.value is error
    operation.assert_called_once()
    retry_sleeps[0].assert_not_called()


@pytest.mark.parametrize("status", [400, 403, 503])
def test_failure_after_throttling_preserves_retry_policy(status):
    error = make_error(status)
    operation = Mock(side_effect=[make_error(429)] * 7 + [error] * 5)

    with pytest.raises(KustoServiceError) as raised:
        retry_request(make_request(), operation)

    assert raised.value is error
    assert operation.call_count == 7 + (5 if status == 503 else 1)


@pytest.mark.asyncio
async def test_cancellation_after_throttling_is_not_retried():
    operation = AsyncMock(side_effect=[make_error(429)] * 7 + [asyncio.CancelledError()])

    with pytest.raises(asyncio.CancelledError):
        await retry_request_async(make_request(), operation)

    assert operation.await_count == 8


def test_managed_streaming_throttling_is_not_retried():
    request = make_request(stream=BytesIO(b"data"))
    request.request_headers["x-ms-client-request-id"] = ManagedStreamingIngestClient._get_request_id(uuid.uuid4(), 0)
    error = make_error(429)
    operation = Mock(side_effect=[error, "ok"])

    with pytest.raises(KustoThrottlingError) as raised:
        retry_request(request, operation)

    assert raised.value is error
    assert operation.call_count == 1


@pytest.mark.asyncio
async def test_managed_streaming_throttling_is_not_retried_async():
    request = make_request(stream=BytesIO(b"data"))
    request.request_headers["x-ms-client-request-id"] = ManagedStreamingIngestClient._get_request_id(uuid.uuid4(), 0)
    error = make_error(429)
    operation = AsyncMock(side_effect=[error, "ok"])

    with pytest.raises(KustoThrottlingError) as raised:
        await retry_request_async(request, operation)

    assert raised.value is error
    assert operation.await_count == 1


def test_managed_streaming_throttling_reaches_queued_fallback(monkeypatch):
    sync_execute = KustoClient._execute

    def execute(client, endpoint, request, properties=None, stream_response=False):
        return retry_request(request, lambda: sync_execute(client, endpoint, request, properties, stream_response))

    monkeypatch.setattr(KustoClient, "_execute", execute)
    endpoint = "https://dummy.kusto.windows.net/v1/rest/ingest/db/table"
    with responses.RequestsMock(assert_all_requests_are_fired=False) as http, ManagedStreamingIngestClient("https://dummy.kusto.windows.net") as client:
        for _ in range(3):
            http.add(responses.POST, endpoint, status=429, json={})
        http.add(responses.POST, endpoint, json={"Tables": [{"TableName": "Table_0", "Columns": [], "Rows": []}]})
        queued_ingest = Mock(return_value=sentinel.queued_result)
        monkeypatch.setattr(client.queued_client, "ingest_from_stream", queued_ingest)
        client._set_retry_settings(0)

        assert client.ingest_from_stream(BytesIO(b"1\n"), IngestionProperties(database="db", table="table")) is sentinel.queued_result

        queued_ingest.assert_called_once()
        assert len(http.calls) == 3
        for attempt, call in enumerate(http.calls):
            request_id = call.request.headers["x-ms-client-request-id"]
            assert isinstance(request_id, str)
            assert request_id.endswith(f";{attempt}")


@pytest.mark.parametrize("status", [400, 401, 403])
def test_permanent_failure_is_not_retried(status):
    error = make_error(status)
    operation = Mock(side_effect=error)

    with pytest.raises(KustoServiceError) as raised:
        retry_request(make_request(), operation)

    assert raised.value is error
    assert operation.call_count == 1


def test_permanent_api_failure_is_not_retried():
    response = Response()
    response.status_code = 500
    error = KustoApiError({"error": {"code": "Permanent", "message": "Permanent failure", "@permanent": True}}, http_response=response)
    operation = Mock(side_effect=error)

    with pytest.raises(KustoApiError):
        retry_request(make_request(), operation)

    assert operation.call_count == 1


@pytest.mark.parametrize("query", [".ingest inline into table t <| 1", ".create table t (x:int)"])
def test_ambiguous_write_failure_is_not_retried(query):
    operation = Mock(side_effect=make_error(503))

    with pytest.raises(KustoServiceError):
        retry_request(make_request(query), operation)

    assert operation.call_count == 1


@pytest.mark.parametrize("query, retryable", [("table | count", True), (".ingest inline into table t <| 1", False)])
def test_network_failure_is_retried_only_for_reads(query, retryable):
    operation = Mock(side_effect=[KustoNetworkError("https://dummy.kusto.windows.net"), "ok"])

    if retryable:
        assert retry_request(make_request(query), operation) == "ok"
        assert operation.call_count == 2
    else:
        with pytest.raises(KustoNetworkError):
            retry_request(make_request(query), operation)
        assert operation.call_count == 1


def test_throttled_stream_is_rewound_to_original_position():
    stream = BytesIO(b"prefix-data")
    stream.seek(7)
    bodies = []

    def ingest():
        bodies.append(stream.read())
        if len(bodies) == 1:
            raise make_error(429)
        return "ok"

    assert retry_request(make_request(stream=stream), ingest) == "ok"
    assert bodies == [b"data", b"data"]


def test_non_replayable_stream_is_not_retried():
    class NonReplayableStream(BytesIO):
        def seekable(self):
            return False

    operation = Mock(side_effect=make_error(429))

    with pytest.raises(KustoThrottlingError):
        retry_request(make_request(stream=NonReplayableStream(b"data")), operation)

    assert operation.call_count == 1


@pytest.mark.parametrize("http_date", [False, True])
def test_retry_after_is_respected(http_date, retry_sleeps):
    header = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=60), usegmt=True) if http_date else "60"
    operation = Mock(side_effect=[make_error(429, {"Retry-After": header}), "ok"])

    assert retry_request(make_request(), operation) == "ok"

    assert 58 <= retry_sleeps[0].call_args.args[0] <= 60


def test_invalid_retry_after_warns_and_uses_backoff(caplog):
    operation = Mock(side_effect=[make_error(429, {"Retry-After": "invalid"}), "ok"])

    assert retry_request(make_request(), operation) == "ok"

    assert "invalid Retry-After" in caplog.text
