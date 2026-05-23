#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#  SPDX-License-Identifier: Apache-2.0
#  pyright: reportMissingTypeStubs=false,reportUnknownMemberType=false
#  flake8: noqa: F811
import asyncio
from collections.abc import AsyncGenerator, AsyncIterable, Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass
from inspect import iscoroutinefunction
from io import BytesIO
from typing import TYPE_CHECKING, Any

from awscrt.exceptions import AwsCrtError

if TYPE_CHECKING:
    # pyright doesn't like optional imports. This is reasonable because if we use these
    # in type hints then they'd result in runtime errors.
    # TODO: add integ tests that import these without the dependendency installed
    from awscrt import http as crt_http
    from awscrt import io as crt_io
    from awscrt.aio.http import (
        AIOHttpClientConnectionUnified,
        AIOHttpClientStreamUnified,
    )

try:
    from awscrt import http as crt_http
    from awscrt import io as crt_io
    from awscrt.aio.http import (
        AIOHttpClientConnectionUnified,
        AIOHttpClientStreamUnified,
    )

    HAS_CRT = True
except ImportError:
    HAS_CRT = False  # type: ignore

from smithy_core import interfaces as core_interfaces
from smithy_core.aio import interfaces as core_aio_interfaces
from smithy_core.aio.types import AsyncBytesReader
from smithy_core.aio.utils import read_streaming_blob_async
from smithy_core.exceptions import MissingDependencyError

from .. import Field, Fields
from .. import interfaces as http_interfaces
from ..exceptions import SmithyHTTPError
from . import interfaces as http_aio_interfaces

# Default buffer size for reading from streams (8 KB)
DEFAULT_READ_BUFFER_SIZE = 8192


def _assert_crt() -> None:
    if not HAS_CRT:
        raise MissingDependencyError(
            "Attempted to use awscrt component, but awscrt is not installed."
        )


class _AWSCRTEventLoop:
    def __init__(self) -> None:
        _assert_crt()
        self.bootstrap = self._initialize_default_loop()
        # Shared connection pool slot, lazily populated by the first
        # AWSCRTHTTPClient that runs with ``AWSCRTHTTPClientConfig.connection_pool``
        # set. Living on the eventloop (which is shared across deepcopies of
        # the transport) lets the pool survive ``AWSCRTHTTPClient.__deepcopy__``
        # and provide warm connection reuse across operations.
        self.pool: ConnectionPool | None = None

    def _initialize_default_loop(self) -> "crt_io.ClientBootstrap":
        event_loop_group = crt_io.EventLoopGroup(1)
        host_resolver = crt_io.DefaultHostResolver(event_loop_group)
        return crt_io.ClientBootstrap(event_loop_group, host_resolver)


class AWSCRTHTTPResponse(http_aio_interfaces.HTTPResponse):
    def __init__(
        self,
        *,
        status: int,
        fields: Fields,
        stream: "AIOHttpClientStreamUnified",
        lease: "_Lease | None" = None,
    ) -> None:
        _assert_crt()
        self._status = status
        self._fields = fields
        self._stream = stream
        # Optional pool lease; ownership is transferred from the client's
        # ``send`` path. Released when body iteration terminates (success
        # or exception), returning the connection to the pool's idle list.
        self._lease = lease

    @property
    def status(self) -> int:
        return self._status

    @property
    def fields(self) -> Fields:
        return self._fields

    @property
    def body(self) -> AsyncIterable[bytes]:
        return self.chunks()

    @property
    def reason(self) -> str | None:
        """Optional string provided by the server explaining the status."""
        # TODO: See how CRT exposes reason.
        return None

    async def chunks(self) -> AsyncGenerator[bytes, None]:
        try:
            while True:
                chunk = await self._stream.get_next_response_chunk()
                if chunk:
                    yield chunk
                else:
                    break
        finally:
            if self._lease is not None:
                lease = self._lease
                self._lease = None
                await lease.release()

    def __repr__(self) -> str:
        return (
            f"AWSCRTHTTPResponse("
            f"status={self.status}, "
            f"fields={self.fields!r}, body=...)"
        )


ConnectionPoolKey = tuple[str, str, int | None]
ConnectionPoolDict = dict[ConnectionPoolKey, "AIOHttpClientConnectionUnified"]


@dataclass(kw_only=True)
class ConnectionPoolConfig:
    """Configuration for HTTP connection pooling with lease semantics.

    When set on :class:`AWSCRTHTTPClientConfig.connection_pool`, the client
    opens up to ``max_connections_per_host`` connections to the same
    ``(scheme, host, port)`` triple and grants exclusive leases per request.
    Suited for bidirectional streaming with per-connection stream limits
    (e.g. Polly bidirectional, which advertises one active stream per
    connection) and for fan-out broadcast where parallelism at the TCP/TLS
    layer matters.

    When ``AWSCRTHTTPClientConfig.connection_pool`` is ``None`` (default),
    the client falls back to the existing shared-cache mode: a single
    connection per host is reused for all concurrent requests via HTTP/2
    multiplex.

    :param max_connections_per_host: Cap on the number of concurrent
        connections opened toward the same ``(scheme, host, port)``.
        Acquires beyond the cap wait until a leased connection is released.
    """

    max_connections_per_host: int = 8


class _Lease:
    """Exclusive handle on a pooled connection.

    The lease must be released when the caller is done with the connection.
    The client's send path transfers ownership to the returned
    :class:`AWSCRTHTTPResponse`, which releases on body iteration completion.
    """

    def __init__(
        self,
        pool: "ConnectionPool",
        key: ConnectionPoolKey,
        connection: "AIOHttpClientConnectionUnified",
    ) -> None:
        self._pool = pool
        self._key = key
        self._connection = connection
        self._released = False

    @property
    def connection(self) -> "AIOHttpClientConnectionUnified":
        return self._connection

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        # _Lease is the only legitimate caller of ConnectionPool._release;
        # this private access is intentional and part of the pool's internal
        # contract.
        await self._pool._release(  # pyright: ignore[reportPrivateUsage]
            self._key, self._connection
        )


class ConnectionPool:
    """Bounded HTTP connection pool with lease semantics, keyed on ``(scheme, host, port)``.

    The pool keeps up to ``max_connections_per_host`` connections per key.
    Each acquire grants exclusive use of one connection for the duration of
    the lease. Idle connections are reused by subsequent acquires (preserving
    the TLS/H2 cache benefit); concurrent acquires on the same key each get
    their own connection (opening fresh ones up to the cap). When the cap
    is reached, further acquires wait on a Condition until a release frees
    a slot.

    The pool is normally constructed lazily by :class:`AWSCRTHTTPClient` on
    the first send, attached to the shared :class:`_AWSCRTEventLoop`, so it
    survives ``deepcopy`` of the client transport and provides warm
    connection reuse across operations.
    """

    def __init__(self, *, max_connections_per_host: int = 8) -> None:
        self._max_per_key = max_connections_per_host
        self._idle: dict[ConnectionPoolKey, list[AIOHttpClientConnectionUnified]] = {}
        self._in_use: dict[ConnectionPoolKey, int] = {}
        self._cond = asyncio.Condition()
        self._closed = False

    async def acquire(
        self,
        key: ConnectionPoolKey,
        factory: Callable[[], Awaitable["AIOHttpClientConnectionUnified"]],
    ) -> _Lease:
        """Acquire an exclusive lease for ``key``, opening a new connection if needed.

        :param key: ``(scheme, host, port)`` triple identifying the destination.
        :param factory: Coroutine factory that builds a new connection. Called
            outside the pool's internal lock so concurrent acquires on the
            same key open connections in parallel rather than serially.
        """
        async with self._cond:
            while True:
                idle = self._idle.setdefault(key, [])
                while idle:
                    candidate = idle.pop()
                    if candidate.is_open():
                        self._in_use[key] = self._in_use.get(key, 0) + 1
                        return _Lease(self, key, candidate)
                    # Stale connection: close it and keep looking.
                    await candidate.close()
                count = self._in_use.get(key, 0)
                if count < self._max_per_key:
                    self._in_use[key] = count + 1
                    break
                await self._cond.wait()
        try:
            connection = await factory()
        except BaseException:
            async with self._cond:
                self._in_use[key] = max(0, self._in_use.get(key, 0) - 1)
                self._cond.notify_all()
            raise
        return _Lease(self, key, connection)

    async def _release(
        self,
        key: ConnectionPoolKey,
        connection: "AIOHttpClientConnectionUnified",
    ) -> None:
        async with self._cond:
            self._in_use[key] = max(0, self._in_use.get(key, 0) - 1)
            if self._closed or not connection.is_open():
                await connection.close()
            else:
                self._idle.setdefault(key, []).append(connection)
            self._cond.notify_all()

    async def close(self) -> None:
        """Close every idle connection and mark the pool as closed.

        Connections currently leased survive until their lease releases; on
        release they are closed (not returned to idle) because the pool is
        flagged closed.
        """
        async with self._cond:
            self._closed = True
            idle_snapshot = list(self._idle.items())
            self._idle.clear()
            self._cond.notify_all()
        for _key, conns in idle_snapshot:
            for conn in conns:
                await conn.close()


@dataclass(kw_only=True)
class AWSCRTHTTPClientConfig(http_interfaces.HTTPClientConfiguration):
    """AWS CRT HTTP client configuration.

    :param read_buffer_size: The buffer size in bytes to use when reading from streams.
        Defaults to 8192 (8 KB).
    :param connection_pool: Optional connection pool configuration. When set,
        the client opens up to ``max_connections_per_host`` connections per
        ``(scheme, host, port)`` triple and grants exclusive leases per
        request. When ``None`` (default), the client reuses a single shared
        connection per host via HTTP/2 multiplex.
    """

    read_buffer_size: int = DEFAULT_READ_BUFFER_SIZE
    connection_pool: ConnectionPoolConfig | None = None

    def __post_init__(self) -> None:
        _assert_crt()


class _CRTTimeoutError(Exception):
    """Internal wrapper for CRT timeout errors."""


class AWSCRTHTTPClient(http_aio_interfaces.HTTPClient):
    _HTTP_PORT = 80
    _HTTPS_PORT = 443
    _TIMEOUT_ERROR_NAMES = frozenset(["AWS_IO_SOCKET_TIMEOUT", "AWS_IO_SOCKET_CLOSED"])

    TIMEOUT_EXCEPTIONS = (_CRTTimeoutError,)

    def __init__(
        self,
        eventloop: _AWSCRTEventLoop | None = None,
        client_config: AWSCRTHTTPClientConfig | None = None,
    ) -> None:
        """
        :param client_config: Configuration that applies to all requests made with this
        client.
        """
        _assert_crt()
        self._config = client_config or AWSCRTHTTPClientConfig()
        if eventloop is None:
            eventloop = _AWSCRTEventLoop()
        self._eventloop = eventloop
        self._client_bootstrap = self._eventloop.bootstrap
        self._tls_ctx = crt_io.ClientTlsContext(crt_io.TlsContextOptions())
        self._socket_options = crt_io.SocketOptions()
        self._connections: ConnectionPoolDict = {}

    async def send(
        self,
        request: http_aio_interfaces.HTTPRequest,
        *,
        request_config: http_aio_interfaces.HTTPRequestConfiguration | None = None,
    ) -> AWSCRTHTTPResponse:
        """Send HTTP request using awscrt client.

        :param request: The request including destination URI, fields, payload.
        :param request_config: Configuration specific to this request.
        """
        try:
            crt_request = self._marshal_request(request)
            if self._config.connection_pool is not None:
                return await self._send_via_pool(crt_request, request)
            return await self._send_via_cache(crt_request, request)
        except AwsCrtError as e:
            if e.name in self._TIMEOUT_ERROR_NAMES:
                raise _CRTTimeoutError(f"CRT {e.name}: {e.message}") from e
            raise

    async def _send_via_cache(
        self,
        crt_request: "crt_http.HttpRequest",
        request: http_aio_interfaces.HTTPRequest,
    ) -> AWSCRTHTTPResponse:
        connection = await self._get_connection(request.destination)
        crt_stream = await self._issue_stream(connection, crt_request, request.body)
        return await self._await_response(crt_stream)

    async def _send_via_pool(
        self,
        crt_request: "crt_http.HttpRequest",
        request: http_aio_interfaces.HTTPRequest,
    ) -> AWSCRTHTTPResponse:
        pool = self._ensure_pool()
        key: ConnectionPoolKey = (
            request.destination.scheme,
            request.destination.host,
            request.destination.port,
        )

        async def _factory() -> "AIOHttpClientConnectionUnified":
            return await self._create_connection(request.destination)

        lease = await pool.acquire(key, _factory)
        try:
            crt_stream = await self._issue_stream(
                lease.connection, crt_request, request.body
            )
            return await self._await_response(crt_stream, lease=lease)
        except BaseException:
            await lease.release()
            raise

    def _ensure_pool(self) -> ConnectionPool:
        # ``connection_pool`` must be set when this is called; ``send``
        # branches on the same condition before reaching here. The explicit
        # guard makes the invariant visible to the type checker.
        pool_config = self._config.connection_pool
        if pool_config is None:
            raise RuntimeError(
                "_ensure_pool called without AWSCRTHTTPClientConfig.connection_pool set"
            )
        if self._eventloop.pool is None:
            self._eventloop.pool = ConnectionPool(
                max_connections_per_host=pool_config.max_connections_per_host,
            )
        return self._eventloop.pool

    async def _issue_stream(
        self,
        connection: "AIOHttpClientConnectionUnified",
        crt_request: "crt_http.HttpRequest",
        body: core_aio_interfaces.StreamingBlob,
    ) -> "AIOHttpClientStreamUnified":
        # request_body_generator is HTTP/2-only in CRT; HTTP/1.1 must use body_stream
        if connection.version is crt_http.HttpVersion.Http2:
            return connection.request(
                crt_request,
                request_body_generator=self._create_body_generator(body),
            )
        if (body_stream := await self._create_body_stream(body)) is not None:
            crt_request.body_stream = body_stream
        return connection.request(crt_request)

    async def _await_response(
        self,
        stream: "AIOHttpClientStreamUnified",
        *,
        lease: "_Lease | None" = None,
    ) -> AWSCRTHTTPResponse:
        status_code = await stream.get_response_status_code()
        headers = await stream.get_response_headers()
        fields = Fields()
        for header_name, header_val in headers:
            try:
                fields[header_name].add(header_val)
            except KeyError:
                fields[header_name] = Field(
                    name=header_name,
                    values=[header_val],
                    kind="header",
                )
        return AWSCRTHTTPResponse(
            status=status_code,
            fields=fields,
            stream=stream,
            lease=lease,
        )

    async def _create_connection(
        self, url: core_interfaces.URI
    ) -> "AIOHttpClientConnectionUnified":
        """Builds and validates connection to ``url``"""
        connection = await self._build_new_connection(url)
        await self._validate_connection(connection)
        return connection

    async def _get_connection(
        self, url: core_interfaces.URI
    ) -> "AIOHttpClientConnectionUnified":
        # TODO: Use CRT connection pooling instead of this basic kind
        connection_key = (url.scheme, url.host, url.port)
        connection = self._connections.get(connection_key)

        if connection and connection.is_open():
            return connection

        connection = await self._create_connection(url)
        self._connections[connection_key] = connection
        return connection

    async def _build_new_connection(
        self, url: core_interfaces.URI
    ) -> "AIOHttpClientConnectionUnified":
        if url.scheme == "http":
            port = self._HTTP_PORT
            tls_connection_options = None
        elif url.scheme == "https":
            port = self._HTTPS_PORT
            tls_connection_options = self._tls_ctx.new_connection_options()
            tls_connection_options.set_server_name(url.host)
            # TODO: Support TLS configuration, including alpn
            tls_connection_options.set_alpn_list(["h2", "http/1.1"])
        else:
            raise SmithyHTTPError(
                f"AWSCRTHTTPClient does not support URL scheme {url.scheme}"
            )
        if url.port is not None:
            port = url.port

        return await AIOHttpClientConnectionUnified.new(
            bootstrap=self._client_bootstrap,
            host_name=url.host,
            port=port,
            socket_options=self._socket_options,
            tls_connection_options=tls_connection_options,
        )

    async def _validate_connection(
        self, connection: "AIOHttpClientConnectionUnified"
    ) -> None:
        """Validates an existing connection against the client config.

        Checks performed:
        * If ``force_http_2`` is enabled: Is the connection HTTP/2?
        """
        force_http_2 = self._config.force_http_2
        if force_http_2 and connection.version is not crt_http.HttpVersion.Http2:
            await connection.close()
            negotiated = crt_http.HttpVersion(connection.version).name
            raise SmithyHTTPError(f"HTTP/2 could not be negotiated: {negotiated}")

    def _render_path(self, url: core_interfaces.URI) -> str:
        path = url.path if url.path is not None else "/"
        query = f"?{url.query}" if url.query is not None else ""
        return f"{path}{query}"

    def _marshal_request(
        self, request: http_aio_interfaces.HTTPRequest
    ) -> "crt_http.HttpRequest":
        """Create :py:class:`awscrt.http.HttpRequest` from
        :py:class:`smithy_http.aio.HTTPRequest`"""
        headers_list: list[tuple[str, str]] = []
        if "host" not in request.fields:
            request.fields.set_field(
                Field(name="host", values=[request.destination.netloc])
            )

        if "accept" not in request.fields:
            request.fields.set_field(Field(name="accept", values=["*/*"]))

        for fld in request.fields.entries.values():
            if fld.kind != "header":
                continue
            for val in fld.values:
                headers_list.append((fld.name, val))

        path = self._render_path(request.destination)
        headers = crt_http.HttpHeaders(headers_list)

        crt_request = crt_http.HttpRequest(
            method=request.method,
            path=path,
            headers=headers,
        )
        return crt_request

    async def _create_body_stream(
        self, body: core_aio_interfaces.StreamingBlob
    ) -> core_interfaces.BytesReader | None:
        """Convert various body types to a bytes reader for CRT HTTP/1.1."""
        if core_interfaces.is_bytes_reader(body):
            return body
        buffered = await read_streaming_blob_async(body)
        return BytesIO(buffered) if buffered else None

    async def _create_body_generator(
        self, body: core_aio_interfaces.StreamingBlob
    ) -> AsyncGenerator[bytes, None]:
        """Convert various body types to async generator for request_body_generator."""
        if isinstance(body, bytes):
            # Yield the entire body as a single chunk
            yield body
        elif isinstance(body, bytearray):
            # Convert bytearray to bytes
            yield bytes(body)
        elif isinstance(body, AsyncIterable):
            # Already async iterable, just yield from it.
            # Check this before AsyncByteStream since AsyncBytesReader implements both.
            async for chunk in body:
                if isinstance(chunk, bytearray):
                    yield bytes(chunk)
                else:
                    yield chunk
        elif iscoroutinefunction(getattr(body, "read", None)) and isinstance(
            body,  # type: ignore[reportGeneralTypeIssues]
            core_aio_interfaces.AsyncByteStream,  # type: ignore[reportGeneralTypeIssues]
        ):
            # AsyncByteStream has async read method but is not iterable
            while True:
                chunk = await body.read(self._config.read_buffer_size)
                if not chunk:
                    break
                if isinstance(chunk, bytearray):
                    yield bytes(chunk)
                else:
                    yield chunk
        else:
            # Assume it's a sync BytesReader, wrap it in AsyncBytesReader
            async_reader = AsyncBytesReader(body)
            async for chunk in async_reader:
                if isinstance(chunk, bytearray):
                    yield bytes(chunk)
                else:
                    yield chunk

    def __deepcopy__(self, memo: Any) -> "AWSCRTHTTPClient":
        return AWSCRTHTTPClient(
            eventloop=self._eventloop,
            client_config=deepcopy(self._config),
        )
