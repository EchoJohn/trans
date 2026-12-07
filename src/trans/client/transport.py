"""Transport abstraction and Direct HTTPS transport with TLS fingerprint pinning."""

from __future__ import annotations

import asyncio
import ssl
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Callable

import httpcore
import httpx

from trans.common.config import ClientConfig
from trans.common.models import (
    ChunkNackRequest,
    CreateJobRequest,
    HealthResponse,
    JobSummary,
    Manifest,
)
from trans.common.tls import cert_der_fingerprint, make_pinned_ssl_context, normalize_fingerprint

DOWNLOAD_BLOCK_SIZE = 256 * 1024


class TransportError(Exception):
    """Base error for client-to-agent transport operations."""


class JobFailedOnAgentError(TransportError):
    """Raised when the VPS agent reports that the job failed or was cancelled."""


class ChunkAlreadyAckedError(TransportError):
    """Raised when a chunk returns 410 Gone because it was already ACKed."""


class _PinnedStream(httpcore.AsyncNetworkStream):
    """Wraps an httpcore AsyncNetworkStream to enforce SHA-256 cert fingerprint pinning on TLS."""

    def __init__(self, inner: httpcore.AsyncNetworkStream, expected_fp: str) -> None:
        self._inner = inner
        self._expected_fp = expected_fp

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return await self._inner.read(max_bytes, timeout=timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await self._inner.write(buffer, timeout=timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        tls_stream = await self._inner.start_tls(
            ssl_context, server_hostname=server_hostname, timeout=timeout
        )
        ssl_obj = tls_stream.get_extra_info("ssl_object")
        if ssl_obj is None:
            await tls_stream.aclose()
            raise ssl.SSLError("Could not inspect peer TLS certificate for fingerprint pinning")
        der = ssl_obj.getpeercert(binary_form=True)
        if not der:
            await tls_stream.aclose()
            raise ssl.SSLError("Peer did not present a TLS certificate")
        actual = cert_der_fingerprint(der)
        if actual != self._expected_fp:
            await tls_stream.aclose()
            raise ssl.SSLError(
                f"TLS certificate fingerprint mismatch! expected={self._expected_fp}, actual={actual}"
            )
        return tls_stream

    def get_extra_info(self, info: str) -> object:
        return self._inner.get_extra_info(info)


class _PinnedAnyIOBackend(httpcore.AnyIOBackend):
    def __init__(self, expected_fp: str) -> None:
        super().__init__()
        self._expected_fp = expected_fp

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: object = None,
    ) -> httpcore.AsyncNetworkStream:
        stream = await super().connect_tcp(
            host,
            port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )
        return _PinnedStream(stream, self._expected_fp)


class RelayTransport(ABC):
    """Abstract transport interface (implemented by DirectHTTPSTransport; extensible to OSS relay)."""

    @abstractmethod
    async def aclose(self) -> None:
        ...

    @abstractmethod
    async def health(self) -> HealthResponse:
        ...

    @abstractmethod
    async def create_job(self, req: CreateJobRequest) -> JobSummary:
        ...

    @abstractmethod
    async def list_jobs(self) -> list[JobSummary]:
        ...

    @abstractmethod
    async def get_job(self, job_id: str) -> JobSummary:
        ...

    @abstractmethod
    async def wait_manifest(self, job_id: str, timeout: float = 300.0) -> Manifest:
        ...

    @abstractmethod
    async def cancel_job(self, job_id: str) -> None:
        ...

    @abstractmethod
    async def download_chunk_to_file(
        self,
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        dest_path: Path,
        *,
        expected_length: int,
        on_bytes: Callable[[int], None] | None = None,
    ) -> str:
        """Download full chunk (with Range resume on partial dest_path), returning server SHA-256."""

    @abstractmethod
    async def ack_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> bool:
        ...

    @abstractmethod
    async def nack_chunk(self, job_id: str, file_idx: int, chunk_idx: int, reason: str) -> None:
        ...


class DirectHTTPSTransport(RelayTransport):
    """Direct HTTPS connection from lab client to VPS trans-agent."""

    def __init__(
        self,
        config: ClientConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self._own_client = http_client is None
        if http_client is not None:
            self._client = http_client
        else:
            headers = {"Authorization": f"Bearer {config.token}"} if config.token else {}
            timeout = httpx.Timeout(
                connect=20.0,
                read=max(60.0, config.request_timeout_seconds),
                write=30.0,
                pool=20.0,
            )
            limits = httpx.Limits(
                max_connections=max(16, config.concurrency * 2 + 4),
                max_keepalive_connections=max(8, config.concurrency + 2),
                # Retire idle keep-alive sockets before uvicorn's 5s default timeout_keep_alive
                keepalive_expiry=3.5,
            )
            if config.tls_fingerprint:
                expected_fp = normalize_fingerprint(config.tls_fingerprint)
                ssl_ctx = make_pinned_ssl_context()
                transport = httpx.AsyncHTTPTransport(verify=ssl_ctx, limits=limits)
                # Inject fingerprint-verifying network backend before any TLS handshake occurs
                transport._pool._network_backend = _PinnedAnyIOBackend(expected_fp)
                self._client = httpx.AsyncClient(
                    base_url=config.server_url.rstrip("/"),
                    headers=headers,
                    timeout=timeout,
                    transport=transport,
                )
            else:
                verify: bool | str = True
                if config.insecure:
                    verify = False
                elif config.ca_cert:
                    verify = str(config.ca_cert)
                self._client = httpx.AsyncClient(
                    base_url=config.server_url.rstrip("/"),
                    headers=headers,
                    timeout=timeout,
                    limits=limits,
                    verify=verify,
                )

    async def aclose(self) -> None:
        if self._own_client:
            await self._client.aclose()

    def _check_error(self, resp: httpx.Response, context: str) -> None:
        if resp.status_code < 400:
            return
        detail = resp.text[:300]
        try:
            data = resp.json()
            if isinstance(data, dict) and "detail" in data:
                detail = str(data["detail"])
        except Exception:
            pass
        raise TransportError(f"{context} failed (HTTP {resp.status_code}): {detail}")

    @staticmethod
    def _is_ssl_error(exc: BaseException) -> bool:
        cur: BaseException | None = exc
        seen: set[int] = set()
        while cur is not None and id(cur) not in seen:
            seen.add(id(cur))
            if isinstance(cur, ssl.SSLError):
                return True
            cur = cur.__cause__ or cur.__context__
        return False

    async def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        max_retries: int = 6,
        **kwargs: object,
    ) -> httpx.Response:
        """Send a control HTTP request with automatic retry on transient disconnects / timeouts."""
        retryable = (
            httpx.RemoteProtocolError,
            httpx.NetworkError,
            httpx.TimeoutException,
            OSError,
        )
        for attempt in range(1, max_retries + 1):
            try:
                return await self._client.request(method, url, **kwargs)
            except ssl.SSLError:
                raise
            except retryable as exc:
                if self._is_ssl_error(exc):
                    raise
                if attempt >= max_retries:
                    raise TransportError(
                        f"{method} {url} failed after {max_retries} attempts: {exc}"
                    ) from exc
                await asyncio.sleep(min(8.0, 0.4 * (2 ** (attempt - 1))))
        raise AssertionError("unreachable")

    async def health(self) -> HealthResponse:
        resp = await self._request_with_retry("GET", "/health")
        self._check_error(resp, "GET /health")
        return HealthResponse.model_validate(resp.json())

    async def create_job(self, req: CreateJobRequest) -> JobSummary:
        resp = await self._request_with_retry(
            "POST", "/jobs", json=req.model_dump(mode="json")
        )
        self._check_error(resp, "POST /jobs")
        return JobSummary.model_validate(resp.json())

    async def list_jobs(self) -> list[JobSummary]:
        resp = await self._request_with_retry("GET", "/jobs")
        self._check_error(resp, "GET /jobs")
        return [JobSummary.model_validate(item) for item in resp.json()]

    async def get_job(self, job_id: str) -> JobSummary:
        resp = await self._request_with_retry("GET", f"/jobs/{job_id}")
        self._check_error(resp, f"GET /jobs/{job_id}")
        return JobSummary.model_validate(resp.json())

    async def wait_manifest(self, job_id: str, timeout: float = 300.0) -> Manifest:
        deadline = time.monotonic() + timeout
        while True:
            resp = await self._request_with_retry("GET", f"/jobs/{job_id}/manifest")
            if resp.status_code == 200:
                return Manifest.model_validate(resp.json())
            if resp.status_code == 202:
                if time.monotonic() >= deadline:
                    raise TransportError(f"Timed out waiting for manifest of job {job_id}")
                await asyncio.sleep(0.3)
                continue
            if resp.status_code in (410, 500):
                detail = resp.text[:300]
                try:
                    detail = str(resp.json().get("detail", detail))
                except Exception:
                    pass
                raise JobFailedOnAgentError(f"Job {job_id} failed on agent: {detail}")
            self._check_error(resp, f"GET /jobs/{job_id}/manifest")

    async def cancel_job(self, job_id: str) -> None:
        resp = await self._request_with_retry("DELETE", f"/jobs/{job_id}")
        self._check_error(resp, f"DELETE /jobs/{job_id}")

    async def download_chunk_to_file(
        self,
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        dest_path: Path,
        *,
        expected_length: int,
        on_bytes: Callable[[int], None] | None = None,
    ) -> str:
        """Download a chunk to dest_path, resuming with HTTP Range if partial bytes exist."""
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        url = f"/chunks/{job_id}/{file_idx}/{chunk_idx}"
        max_network_retries = 20
        network_errors = 0

        while True:
            existing = dest_path.stat().st_size if dest_path.exists() else 0
            if existing > expected_length:
                dest_path.unlink(missing_ok=True)
                existing = 0

            headers: dict[str, str] = {}
            if existing > 0 and expected_length > 0:
                headers["Range"] = f"bytes={existing}-"

            bytes_this_attempt = 0
            try:
                async with self._client.stream("GET", url, headers=headers) as resp:
                    if resp.status_code == 425:
                        # Chunk not prefetched yet on VPS; retry cleanly
                        await asyncio.sleep(0.25)
                        continue
                    if resp.status_code == 410:
                        raise ChunkAlreadyAckedError(
                            f"Chunk {job_id}/{file_idx}/{chunk_idx} already ACKed or job cancelled"
                        )
                    if resp.status_code == 500:
                        body = await resp.aread()
                        raise JobFailedOnAgentError(
                            f"Job {job_id} failed on agent: {body.decode(errors='replace')[:300]}"
                        )
                    if resp.status_code == 416:
                        # Existing partial file out of range -> restart clean
                        dest_path.unlink(missing_ok=True)
                        continue
                    if resp.status_code not in (200, 206):
                        body = await resp.aread()
                        raise TransportError(
                            f"GET {url} failed (HTTP {resp.status_code}): {body.decode(errors='replace')[:200]}"
                        )

                    server_sha = resp.headers.get("x-chunk-sha256", "")
                    if resp.status_code == 200 and existing > 0:
                        # Server sent full chunk from byte 0
                        existing = 0

                    mode = "ab" if (resp.status_code == 206 and existing > 0) else "wb"
                    with dest_path.open(mode) as f:
                        async for blk in resp.aiter_bytes(DOWNLOAD_BLOCK_SIZE):
                            if not blk:
                                continue
                            f.write(blk)
                            bytes_this_attempt += len(blk)
                            if on_bytes:
                                on_bytes(len(blk))

                    final_size = dest_path.stat().st_size if dest_path.exists() else 0
                    if final_size == expected_length:
                        return server_sha

                    # Short read (connection dropped mid-chunk) -> loop and resume with Range!
                    if bytes_this_attempt > 0:
                        network_errors = 0
                    else:
                        network_errors += 1
                    if network_errors > max_network_retries:
                        raise TransportError(
                            f"Chunk {job_id}/{file_idx}/{chunk_idx} incomplete after retries "
                            f"({final_size}/{expected_length} bytes)"
                        )
                    await asyncio.sleep(min(10.0, 0.5 * max(1, network_errors)))

            except (ChunkAlreadyAckedError, JobFailedOnAgentError, TransportError, ssl.SSLError):
                raise
            except (httpx.HTTPError, OSError) as exc:
                if bytes_this_attempt > 0:
                    network_errors = 0
                else:
                    network_errors += 1
                if network_errors > max_network_retries:
                    raise TransportError(
                        f"Network error downloading {url} after {max_network_retries} retries: {exc}"
                    ) from exc
                await asyncio.sleep(min(10.0, 0.5 * max(1, network_errors)))

    async def ack_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> bool:
        resp = await self._request_with_retry("POST", f"/chunks/{job_id}/{file_idx}/{chunk_idx}/ack")
        if resp.status_code == 404:
            return False
        self._check_error(resp, f"POST /chunks/{job_id}/{file_idx}/{chunk_idx}/ack")
        return bool(resp.json().get("job_completed", False))

    async def nack_chunk(self, job_id: str, file_idx: int, chunk_idx: int, reason: str) -> None:
        resp = await self._request_with_retry(
            "POST",
            f"/chunks/{job_id}/{file_idx}/{chunk_idx}/nack",
            json=ChunkNackRequest(reason=reason).model_dump(),
        )
        self._check_error(resp, f"POST /chunks/{job_id}/{file_idx}/{chunk_idx}/nack")
