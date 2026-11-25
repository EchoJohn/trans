"""Shared test fixtures: fake origin server (Range, non-Range, HF, GitHub, flaky) and live agent runner."""

from __future__ import annotations

import asyncio
import hashlib
import socket
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request, Response

from trans.agent.api import _parse_range_header, create_app
from trans.agent.resolvers import (
    GitHubResolver,
    HttpResolver,
    HuggingFaceResolver,
    RcloneResolver,
    ResolverRegistry,
)
from trans.common.config import AgentConfig


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class BackgroundServer:
    """Runs a FastAPI/uvicorn app in a background daemon thread for real HTTP(S) tests."""

    def __init__(
        self,
        app: FastAPI,
        *,
        host: str = "127.0.0.1",
        port: int | None = None,
        ssl_certfile: Path | None = None,
        ssl_keyfile: Path | None = None,
    ) -> None:
        self.host = host
        self.port = port or find_free_port()
        self.scheme = "https" if ssl_certfile else "http"
        self.url = f"{self.scheme}://{self.host}:{self.port}"
        self._config = uvicorn.Config(
            app,
            host=self.host,
            port=self.port,
            log_level="error",
            ssl_certfile=str(ssl_certfile) if ssl_certfile else None,
            ssl_keyfile=str(ssl_keyfile) if ssl_keyfile else None,
        )
        self._server = uvicorn.Server(self._config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def start(self) -> "BackgroundServer":
        self._thread.start()
        deadline = time.monotonic() + 10.0
        while not self._server.started:
            if time.monotonic() > deadline:
                raise RuntimeError(f"Server on {self.url} failed to start in time")
            time.sleep(0.02)
        return self

    def stop(self) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)


@dataclass
class FakeOriginState:
    files: dict[str, bytes] = field(default_factory=dict)
    flaky_failures_left: dict[str, int] = field(default_factory=dict)
    hf_commit: str = "a1b2c3d4e5f60000111122223333444455556666"
    hf_required_token: str | None = None
    hf_files: dict[str, bytes] = field(default_factory=dict)
    hf_resolve_hits: dict[str, int] = field(default_factory=dict)
    gh_release_assets: dict[str, bytes] = field(default_factory=dict)
    gh_repo_files: dict[str, bytes] = field(default_factory=dict)


def create_fake_origin_app(state: FakeOriginState) -> FastAPI:
    app = FastAPI()

    @app.api_route("/range/{name:path}", methods=["GET", "HEAD"])
    async def serve_range(
        name: str,
        request: Request,
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        if name not in state.files:
            raise HTTPException(status_code=404, detail="not found")
        data = state.files[name]
        etag = f'"{hashlib.md5(data).hexdigest()}"'
        headers = {"Accept-Ranges": "bytes", "ETag": etag}
        if request.method == "HEAD":
            return Response(status_code=200, headers={**headers, "Content-Length": str(len(data))})
        if range_header and len(data) > 0:
            start, end = _parse_range_header(range_header, len(data))
            chunk = data[start : end + 1]
            return Response(
                content=chunk,
                status_code=206,
                headers={
                    **headers,
                    "Content-Range": f"bytes {start}-{end}/{len(data)}",
                    "Content-Length": str(len(chunk)),
                },
            )
        return Response(content=data, status_code=200, headers={**headers, "Content-Length": str(len(data))})

    @app.api_route("/norange/{name:path}", methods=["GET", "HEAD"])
    async def serve_norange(name: str, request: Request) -> Response:
        if name not in state.files:
            raise HTTPException(status_code=404, detail="not found")
        data = state.files[name]
        headers = {"Content-Length": str(len(data))}
        if request.method == "HEAD":
            return Response(status_code=200, headers=headers)
        return Response(content=data, status_code=200, headers=headers)

    @app.api_route("/flaky/{name:path}", methods=["GET", "HEAD"])
    async def serve_flaky(
        name: str,
        request: Request,
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        if name not in state.files:
            raise HTTPException(status_code=404, detail="not found")
        if request.method == "GET":
            left = state.flaky_failures_left.get(name, 0)
            if left > 0:
                state.flaky_failures_left[name] = left - 1
                raise HTTPException(status_code=503, detail="temporary origin overload")
        return await serve_range(name, request, range_header)

    # --- Fake HuggingFace endpoints ---
    def _check_hf_auth(authorization: str | None) -> None:
        if state.hf_required_token:
            expected = f"Bearer {state.hf_required_token}"
            if authorization != expected:
                raise HTTPException(status_code=401, detail="HF gated repo requires valid token")

    @app.get("/api/models/{org}/{repo}/revision/{rev}")
    async def hf_revision(
        org: str,
        repo: str,
        rev: str,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _check_hf_auth(authorization)
        return {"id": f"{org}/{repo}", "sha": state.hf_commit}

    @app.get("/api/models/{org}/{repo}/tree/{rev}")
    async def hf_tree(
        org: str,
        repo: str,
        rev: str,
        authorization: str | None = Header(default=None),
    ) -> list[dict[str, Any]]:
        _check_hf_auth(authorization)
        items = []
        for rel_path, content in state.hf_files.items():
            sha = hashlib.sha256(content).hexdigest()
            entry: dict[str, Any] = {
                "type": "file",
                "path": rel_path,
                "size": len(content),
                "oid": sha[:40],
            }
            if rel_path.endswith(".safetensors") or len(content) > 4096:
                entry["lfs"] = {"oid": sha, "size": len(content)}
            items.append(entry)
        return items

    @app.api_route("/{org}/{repo}/resolve/{rev}/{rel_path:path}", methods=["GET", "HEAD"])
    async def hf_resolve(
        org: str,
        repo: str,
        rev: str,
        rel_path: str,
        request: Request,
        authorization: str | None = Header(default=None),
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        _check_hf_auth(authorization)
        if rel_path not in state.hf_files:
            raise HTTPException(status_code=404, detail="file not found")
        state.hf_resolve_hits[rel_path] = state.hf_resolve_hits.get(rel_path, 0) + 1
        data = state.hf_files[rel_path]
        headers = {"Accept-Ranges": "bytes"}
        if request.method == "HEAD":
            return Response(status_code=200, headers={**headers, "Content-Length": str(len(data))})
        if range_header and len(data) > 0:
            start, end = _parse_range_header(range_header, len(data))
            chunk = data[start : end + 1]
            return Response(
                content=chunk,
                status_code=206,
                headers={
                    **headers,
                    "Content-Range": f"bytes {start}-{end}/{len(data)}",
                    "Content-Length": str(len(chunk)),
                },
            )
        return Response(content=data, status_code=200, headers={**headers, "Content-Length": str(len(data))})

    # --- Fake GitHub endpoints ---
    @app.get("/repos/{owner}/{repo}/releases/tags/{tag}")
    async def gh_release(owner: str, repo: str, tag: str, request: Request) -> dict[str, Any]:
        base = str(request.base_url).rstrip("/")
        assets = []
        for name, content in state.gh_release_assets.items():
            assets.append(
                {
                    "name": name,
                    "size": len(content),
                    "url": f"{base}/gh-asset/{name}",
                    "browser_download_url": f"{base}/gh-asset/{name}",
                }
            )
        return {"tag_name": tag, "assets": assets}

    @app.get("/gh-asset/{name:path}")
    async def gh_asset(
        name: str,
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        if name not in state.gh_release_assets:
            raise HTTPException(status_code=404)
        data = state.gh_release_assets[name]
        if range_header and len(data) > 0:
            start, end = _parse_range_header(range_header, len(data))
            chunk = data[start : end + 1]
            return Response(
                content=chunk,
                status_code=206,
                headers={
                    "Accept-Ranges": "bytes",
                    "Content-Range": f"bytes {start}-{end}/{len(data)}",
                    "Content-Length": str(len(chunk)),
                },
            )
        return Response(content=data, status_code=200, headers={"Content-Length": str(len(data))})

    @app.get("/repos/{owner}/{repo}/commits/{ref}")
    async def gh_commit(owner: str, repo: str, ref: str) -> dict[str, Any]:
        return {"sha": "deadbeef1234567890"}

    @app.get("/repos/{owner}/{repo}/git/trees/{sha}")
    async def gh_tree(owner: str, repo: str, sha: str) -> dict[str, Any]:
        return {
            "tree": [
                {"path": p, "type": "blob", "size": len(d), "sha": hashlib.sha1(d).hexdigest()}
                for p, d in state.gh_repo_files.items()
            ]
        }

    @app.get("/raw/{owner}/{repo}/{sha}/{rel_path:path}")
    async def gh_raw(
        owner: str,
        repo: str,
        sha: str,
        rel_path: str,
        range_header: str | None = Header(default=None, alias="Range"),
    ) -> Response:
        if rel_path not in state.gh_repo_files:
            raise HTTPException(status_code=404)
        data = state.gh_repo_files[rel_path]
        if range_header and len(data) > 0:
            start, end = _parse_range_header(range_header, len(data))
            chunk = data[start : end + 1]
            return Response(
                content=chunk,
                status_code=206,
                headers={
                    "Accept-Ranges": "bytes",
                    "Content-Range": f"bytes {start}-{end}/{len(data)}",
                    "Content-Length": str(len(chunk)),
                },
            )
        return Response(content=data, status_code=200, headers={"Content-Length": str(len(data))})

    return app


@pytest.fixture
def origin_server():
    state = FakeOriginState()
    app = create_fake_origin_app(state)
    srv = BackgroundServer(app).start()
    try:
        yield srv, state
    finally:
        srv.stop()


def make_test_registry(origin_url: str) -> ResolverRegistry:
    return ResolverRegistry(
        [
            HuggingFaceResolver(endpoint=origin_url),
            GitHubResolver(api_base=origin_url, raw_base=f"{origin_url}/raw"),
            RcloneResolver(),
            HttpResolver(),
        ]
    )


def start_agent(
    tmp_path: Path,
    origin_url: str,
    *,
    buffer_max_bytes: int = 128 * 1024,
    token: str = "test-secret-token",
    hf_token: str | None = None,
    port: int | None = None,
    tls_cert: Path | None = None,
    tls_key: Path | None = None,
    stalled_timeout_seconds: int = 3600,
) -> tuple[BackgroundServer, AgentConfig, FastAPI]:
    cfg = AgentConfig(
        host="127.0.0.1",
        port=port or find_free_port(),
        token=token,
        data_dir=tmp_path / "agent_data",
        buffer_max_bytes=buffer_max_bytes,
        min_free_bytes=0,  # disable real host disk margin check in unit tests
        prefetch_concurrency=3,
        long_poll_timeout_seconds=5.0,
        max_retries=4,
        hf_token=hf_token,
        tls_cert=tls_cert,
        tls_key=tls_key,
        stalled_timeout_seconds=stalled_timeout_seconds,
        gc_interval_seconds=600,
    )
    app = create_app(cfg, registry=make_test_registry(origin_url))
    srv = BackgroundServer(
        app,
        port=cfg.port,
        ssl_certfile=tls_cert,
        ssl_keyfile=tls_key,
    ).start()
    return srv, cfg, app
