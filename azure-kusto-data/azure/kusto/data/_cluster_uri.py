# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License
"""Strict parsing of cluster URIs.

Trusted-endpoint validation, token-scope selection, cloud-metadata lookup and the HTTP transport must all agree on
which host a cluster URI names. ``urllib.parse`` and ``urllib3``/WHATWG parsers disagree on some malformed inputs (for
example a backslash before ``@``), so such inputs are rejected and every consumer uses the canonical form built here.
"""

import ipaddress
import re
from typing import NamedTuple, Optional, cast
from urllib.parse import SplitResult, urlsplit

from requests import PreparedRequest
from requests.exceptions import RequestException
from urllib3.exceptions import LocationParseError
from urllib3.util import parse_url

from .exceptions import KustoClientInvalidConnectionStringException

_ALLOWED_SCHEMES = ("http", "https")
_HOSTNAME_PATTERN = re.compile(r"[a-z0-9_-]+(\.[a-z0-9_-]+)*\.?")
_TRUSTED_ENDPOINTS_HELP = "please see https://aka.ms/kustotrustedendpoints"


class ParsedClusterUri(NamedTuple):
    scheme: str
    hostname: str
    port: Optional[int]
    path: str

    @property
    def origin(self) -> str:
        host = f"[{self.hostname}]" if ":" in self.hostname else self.hostname
        return f"{self.scheme}://{host}" + (f":{self.port}" if self.port is not None else "")

    @property
    def uri(self) -> str:
        return self.origin + self.path


def _invalid(reason: str) -> KustoClientInvalidConnectionStringException:
    # The URI itself is deliberately not echoed, since it may carry credentials in its userinfo section.
    return KustoClientInvalidConnectionStringException(f"The cluster URI is malformed: {reason}; {_TRUSTED_ENDPOINTS_HELP}")


def _has_forbidden_characters(value: str) -> bool:
    return _has_backslash_or_control_characters(value) or any(c.isspace() or not c.isascii() for c in value)


def _has_backslash_or_control_characters(value: str) -> bool:
    return any(c == "\\" or ord(c) < 0x20 or ord(c) == 0x7F for c in value)


def split_cluster_uri(uri: str) -> SplitResult:
    """Splits a cluster URI, rejecting anything in its authority that other URL parsers could read differently.

    The host and port are checked here rather than only in parse_cluster_uri, so that the connection-string builder
    rejects a first fragment such as "https://user:pa" (from "https://user:pa;ss@host" split at ";") before the rest of
    the password is read as further settings. Sanitized errors are raised outside exception handlers so that the
    original, possibly credential-bearing, parser error is not retained as their context.
    """
    # URL parsers strip or reinterpret backslashes and control characters differently, so they are rejected anywhere.
    # Spaces and non-ASCII characters only matter in the authority: in a path (e.g. a database name) both HTTP
    # transports percent-encode them identically.
    if _has_backslash_or_control_characters(uri):
        raise _invalid("it contains a backslash or control character")
    try:
        parts: Optional[SplitResult] = urlsplit(uri)
    except ValueError:
        parts = None
    if parts is None:
        raise _invalid("it has an invalid authority")

    netloc = parts.netloc
    if not netloc:
        return parts
    if _has_forbidden_characters(netloc):
        raise _invalid("its host contains whitespace or a non-ASCII character")
    if "@" in netloc:
        raise _invalid("user information is not allowed")
    hostname = parts.hostname
    if not hostname or not is_valid_hostname(hostname):
        raise _invalid("it has an invalid host")
    if netloc.startswith("[") and ":" not in hostname:
        raise _invalid("it has an invalid IPv6 host")
    try:
        valid_port = parts.port is not None or not netloc.endswith(":")
    except ValueError:
        valid_port = False
    if not valid_port:
        raise _invalid("it has an invalid port")
    return parts


def is_valid_hostname(hostname: str) -> bool:
    if not hostname or _has_forbidden_characters(hostname):
        return False
    if _HOSTNAME_PATTERN.fullmatch(hostname.lower()):
        return True
    try:
        ipaddress.ip_address(hostname)
        return True
    except ValueError:
        return False


def parse_cluster_uri(uri: str) -> ParsedClusterUri:
    """Parses an http(s) cluster URI, rejecting any input whose authority could be interpreted differently by other URL parsers."""
    if not uri:
        raise _invalid("it is empty")
    parts = split_cluster_uri(uri)
    if parts.scheme not in _ALLOWED_SCHEMES:
        raise _invalid("only http and https URIs are supported")
    if not parts.netloc:
        raise _invalid("it has no host")
    hostname = cast(str, parts.hostname)
    port = parts.port

    # SplitResult.hostname already normalizes case without changing an IPv6 scope ID. The scope delimiter is written as a
    # literal "%" because urllib3 decodes "%25" while aiohttp/yarl does not, so only that form reaches both transports alike.
    # Like urllib3, a scope of exactly "25" is kept as-is rather than decoded into an empty scope.
    address, delimiter, scope = hostname.partition("%")
    if ":" in address and delimiter and scope.startswith("25") and scope != "25":
        hostname = f"{address}%{scope[2:]}"
    parsed = ParsedClusterUri(parts.scheme, hostname, port, parts.path)

    # Defence in depth: the HTTP transport (requests) parses with urllib3, so both parsers must agree on the authority,
    # both as written and as requests prepares the canonical form that is actually sent.
    prepared = PreparedRequest()
    try:
        prepared.prepare_url(parsed.uri, None)
        transports = [parse_url(uri), parse_url(cast(str, prepared.url))]
    except (RequestException, LocationParseError):
        transports = None
    if transports is None:
        raise _invalid("it is not accepted by the HTTP parser")
    if any((transport.host or "").strip("[]") != hostname or transport.port != port for transport in transports):
        raise _invalid("its host could not be determined unambiguously")

    return parsed


def _parse_if_absolute(uri: Optional[str]) -> Optional[ParsedClusterUri]:
    if not uri:
        raise _invalid("it is empty")
    if "://" in uri or uri.lower().startswith(("http:", "https:")):
        return parse_cluster_uri(uri)
    if _has_forbidden_characters(uri):
        raise _invalid("it contains a backslash, whitespace, control or non-ASCII character")
    if uri.startswith("//") or "@" in uri:
        raise _invalid("an authority or user information without an http(s) scheme is not allowed")
    # Without "://" there is no authority, and HTTP transports refuse to send the request at all, so legacy
    # scheme-less data sources (e.g. "localhost") are kept as-is.
    return None


def normalize_cluster_uri(uri: Optional[str]) -> str:
    """Returns the canonical form of an absolute cluster URI (scheme, host, port and path)."""
    parsed = _parse_if_absolute(uri)
    return parsed.uri if parsed else cast(str, uri)


def cluster_origin(uri: Optional[str]) -> str:
    """Returns the canonical authority (scheme, host and port) of an absolute cluster URI."""
    parsed = _parse_if_absolute(uri)
    return parsed.origin if parsed else cast(str, uri)
