"""Direct HTTP(S) URL resolver."""

from __future__ import annotations

import re
from urllib.parse import unquote, urlparse

import httpx

from trans.agent.resolvers.base import BaseResolver, ResolvedFile, ResolvedSource, ResolverError
from trans.common.config import AgentConfig

_CONTENT_RANGE_RE = re.compile(r"bytes\s+\d+-\d+/(\d+)")
_FILENAME_STAR_RE = re.compile(r"filename\*\s*=\s*[^']*'[^']*'([^;\s]+)", re.IGNORECASE)
_FILENAME_RE = re.compile(r'filename\s*=\s*"?([^";\r\n]+)"?', re.IGNORECASE)


def _filename_from_headers_or_url(headers: httpx.Headers, url: str) -> str:
    cd = headers.get("content-disposition", "")
    if cd:
        m = _FILENAME_STAR_RE.search(cd)
        if m:
            return unquote(m.group(1)).strip()
        m = _FILENAME_RE.search(cd)
        if m:
            return unquote(m.group(1)).strip()
    parsed = urlparse(url)
    name = unquote(parsed.path.rsplit("/", 1)[-1]).strip()
    return name or "download.bin"


class HttpResolver(BaseResolver):
    name = "http"

    def can_handle(self, uri: str) -> bool:
        lower = uri.lower()
        return lower.startswith("http://") or lower.startswith("https://")

    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        size: int | None = None
        supports_range = False
        etag: str | None = None
        final_url = uri
        headers = httpx.Headers()

        # 1. Try HEAD first (request uncompressed representation so Content-Length matches file bytes)
        try:
            resp = await http_client.head(
                uri,
                headers={"Accept-Encoding": "identity"},
                follow_redirects=True,
            )
            if resp.status_code < 400:
                headers = resp.headers
                final_url = str(resp.url)
                ce = headers.get("content-encoding", "").lower()
                if "content-length" in headers and ce in ("", "identity"):
                    try:
                        size = int(headers["content-length"])
                    except ValueError:
                        size = None
                accept_ranges = headers.get("accept-ranges", "").lower()
                supports_range = accept_ranges == "bytes"
                etag = headers.get("etag")
        except httpx.HTTPError:
            pass

        # 2. Probe Range: bytes=0-0 if size unknown or range support unclear
        if size is None or not supports_range:
            try:
                async with http_client.stream(
                    "GET",
                    final_url,
                    headers={"Range": "bytes=0-0", "Accept-Encoding": "identity"},
                    follow_redirects=True,
                ) as resp:
                    if resp.status_code == 206:
                        supports_range = True
                        final_url = str(resp.url)
                        headers = resp.headers
                        etag = etag or headers.get("etag")
                        cr = headers.get("content-range", "")
                        m = _CONTENT_RANGE_RE.match(cr)
                        if m:
                            size = int(m.group(1))
                    elif resp.status_code == 200:
                        supports_range = False
                        final_url = str(resp.url)
                        headers = resp.headers
                        etag = etag or headers.get("etag")
                        if size is None and "content-length" in headers:
                            try:
                                size = int(headers["content-length"])
                            except ValueError:
                                size = None
                    elif resp.status_code >= 400:
                        raise ResolverError(f"HTTP origin returned {resp.status_code} for {uri}")
            except ResolverError:
                raise
            except httpx.HTTPError as exc:
                raise ResolverError(f"Failed to probe {uri}: {exc}") from exc

        if size is None or size < 0:
            raise ResolverError(
                f"Origin did not report Content-Length or Content-Range total size for {uri}"
            )

        filename = _filename_from_headers_or_url(headers, final_url)
        return ResolvedSource(
            source_type="http",
            resolved_revision=etag,
            files=[
                ResolvedFile(
                    rel_path=filename,
                    size=size,
                    backend="http",
                    url=final_url,
                    etag=etag,
                    supports_range=supports_range,
                )
            ],
        )
