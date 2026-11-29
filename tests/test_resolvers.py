"""Tests for M2/M3 resolvers (HF, GitHub, rclone), small-file bundling, HF cache layout, and mirror probe."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from tests.conftest import start_agent
from trans.agent.resolvers.base import ResolverError, sanitize_rel_path
from trans.agent.resolvers.rclone import RcloneResolver, parse_rclone_uri
from trans.client.fetcher import JobRunner
from trans.client.state import ClientStore
from trans.client.transport import DirectHTTPSTransport
from trans.common.config import AgentConfig, ClientConfig
from trans.common.models import ChunkKind, CreateJobRequest


def test_sanitize_rel_path_blocks_traversal() -> None:
    assert sanitize_rel_path("/a/b/c.bin") == "a/b/c.bin"
    assert sanitize_rel_path("subdir\\file.txt") == "subdir/file.txt"
    with pytest.raises(ResolverError):
        sanitize_rel_path("../../etc/passwd")
    with pytest.raises(ResolverError):
        sanitize_rel_path("foo/../../bar")


def test_parse_rclone_uri() -> None:
    assert parse_rclone_uri("rclone://my_s3:bucket/data") == ("my_s3:bucket/data", [])
    assert parse_rclone_uri("gdrive://my_drive:datasets/v1") == ("my_drive:datasets/v1", [])
    assert parse_rclone_uri("gdrive://1AbCxyzFolderId") == (
        "gdrive:",
        ["--drive-root-folder-id", "1AbCxyzFolderId"],
    )
    with pytest.raises(ResolverError):
        parse_rclone_uri("rclone://missing_colon")


async def test_m2_hf_gated_bundle_filter_and_hf_cache_layout(tmp_path: Path, origin_server) -> None:
    """HF gated model: VPS token auth, commit pin, include/exclude, small-file bundle, hf-cache layout."""
    origin, state = origin_server
    state.hf_required_token = "hf_secret_vps_only"
    weights = os.urandom(96 * 1024 + 55)
    config_json = b'{"model_type": "llama", "hidden_size": 4096}'
    tokenizer_json = b'{"version": "1.0"}'
    empty_file = b""
    ignored_file = b"should be excluded by filter"

    state.hf_files = {
        "model.safetensors": weights,
        "config.json": config_json,
        "tokenizer/tokenizer.json": tokenizer_json,
        "empty.txt": empty_file,
        "README.md": ignored_file,
    }

    chunk_size = 32 * 1024
    agent_srv, agent_cfg, _ = start_agent(
        tmp_path,
        origin.url,
        buffer_max_bytes=128 * 1024,
        hf_token="hf_secret_vps_only",
    )
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=3,
        chunk_size=chunk_size,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        summary = await transport.create_job(
            CreateJobRequest(
                source="hf://meta-llama/Llama-Test@main",
                exclude=["README.md"],
                chunk_size=chunk_size,
            )
        )
        manifest = await transport.wait_manifest(summary.job_id)

        # Verify revision pinned, README excluded, and small files bundled
        assert manifest.resolved_revision == state.hf_commit
        assert manifest.repo_id == "meta-llama/Llama-Test"
        rel_paths = {f.rel_path for f in manifest.files}
        assert rel_paths == {"model.safetensors", "config.json", "tokenizer/tokenizer.json", "empty.txt"}
        assert any(ch.kind == ChunkKind.BUNDLE for ch in manifest.chunks)
        # Ensure VPS HF token is never leaked in manifest JSON
        assert "hf_secret_vps_only" not in manifest.model_dump_json()

        # Download into hf-cache layout
        cache_dir = tmp_path / "hf_cache"
        await JobRunner(client_cfg, store, transport).run_job(
            manifest, cache_dir, layout="hf-cache"
        )

        repo_cache = cache_dir / "models--meta-llama--Llama-Test"
        assert (repo_cache / "refs" / "main").read_text(encoding="utf-8") == state.hf_commit

        snap = repo_cache / "snapshots" / state.hf_commit
        assert (snap / "model.safetensors").read_bytes() == weights
        assert (snap / "config.json").read_bytes() == config_json
        assert (snap / "tokenizer" / "tokenizer.json").read_bytes() == tokenizer_json
        assert (snap / "empty.txt").read_bytes() == b""

        weights_sha = hashlib.sha256(weights).hexdigest()
        assert (repo_cache / "blobs" / weights_sha).read_bytes() == weights
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m2_domestic_mirror_shortcut(tmp_path: Path, origin_server) -> None:
    """When domestic mirror has the HF file with matching SHA-256, client downloads directly & ACKs VPS."""
    origin, state = origin_server
    weights = os.urandom(64 * 1024)
    state.hf_files = {"model.safetensors": weights}

    agent_srv, agent_cfg, _ = start_agent(tmp_path, origin.url, buffer_max_bytes=128 * 1024)
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=2,
        chunk_size=32 * 1024,
        hf_mirror_url=origin.url,  # Point domestic mirror to fake origin
        try_mirror_first=True,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        summary = await transport.create_job(
            CreateJobRequest(source="hf://org/mirror-model", chunk_size=32 * 1024)
        )
        manifest = await transport.wait_manifest(summary.job_id)
        out_dir = tmp_path / "out_mirror"
        await JobRunner(client_cfg, store, transport).run_job(
            manifest, out_dir, try_mirror_first=True
        )
        assert (out_dir / "model.safetensors").read_bytes() == weights
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m3_github_release_and_repo(tmp_path: Path, origin_server) -> None:
    """Verify both gh-release:// and gh:// resolvers end-to-end."""
    origin, state = origin_server
    asset_bytes = os.urandom(50 * 1024)
    state.gh_release_assets = {"tool-linux.tar.gz": asset_bytes}
    state.gh_repo_files = {
        "src/app.py": b"print('hello')\n",
        "README.md": b"# Demo\n",
    }

    agent_srv, agent_cfg, _ = start_agent(tmp_path, origin.url, buffer_max_bytes=128 * 1024)
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=2,
        chunk_size=16 * 1024,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        # 1. GitHub release asset
        s1 = await transport.create_job(
            CreateJobRequest(source="gh-release://acme/demo@v1.0.0", chunk_size=16 * 1024)
        )
        m1 = await transport.wait_manifest(s1.job_id)
        assert m1.resolved_revision == "v1.0.0"
        await JobRunner(client_cfg, store, transport).run_job(m1, tmp_path / "rel_out")
        assert (tmp_path / "rel_out" / "tool-linux.tar.gz").read_bytes() == asset_bytes

        # 2. GitHub repo files
        s2 = await transport.create_job(
            CreateJobRequest(source="gh://acme/demo@main", chunk_size=16 * 1024)
        )
        m2 = await transport.wait_manifest(s2.job_id)
        await JobRunner(client_cfg, store, transport).run_job(m2, tmp_path / "repo_out")
        assert (tmp_path / "repo_out" / "src" / "app.py").read_bytes() == b"print('hello')\n"
        assert (tmp_path / "repo_out" / "README.md").read_bytes() == b"# Demo\n"
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m3_rclone_resolver_mocked() -> None:
    """Verify RcloneResolver parses rclone lsjson output cleanly."""
    fake_json = (
        b'[{"Path":"sub/data.parquet","Size":1048576,"IsDir":false,'
        b'"Hashes":{"sha256":"' + b"a" * 64 + b'"}}]'
    )
    fake_proc = AsyncMock()
    fake_proc.returncode = 0
    fake_proc.communicate = AsyncMock(return_value=(fake_json, b""))

    with patch("asyncio.create_subprocess_exec", return_value=fake_proc):
        resolver = RcloneResolver()
        async with httpx.AsyncClient() as client:
            res = await resolver.resolve(
                "gdrive://1FolderIdXYZ",
                revision=None,
                config=AgentConfig(),
                http_client=client,
            )
    assert res.source_type == "rclone"
    assert len(res.files) == 1
    assert res.files[0].rel_path == "sub/data.parquet"
    assert res.files[0].rclone_spec == "gdrive:sub/data.parquet"
    assert res.files[0].rclone_extra_args == ["--drive-root-folder-id", "1FolderIdXYZ"]
    assert res.files[0].sha256 == "a" * 64


async def test_m3_rclone_bundle_batch_copy(tmp_path: Path) -> None:
    """Verify rclone bundle downloads multiple small files in a single batch `rclone copy` call."""
    from trans.agent.prefetcher import Prefetcher
    from trans.agent.resolvers.base import ResolvedFile, ResolvedSource
    from trans.agent.state import AgentStore, build_manifest

    cfg = AgentConfig(data_dir=tmp_path / "agent_data")
    store = AgentStore(cfg.db_path, cfg.buffer_dir)
    f1 = b"print('a')\n"
    f2 = b"print('bb')\n"
    resolved = ResolvedSource(
        source_type="rclone",
        files=[
            ResolvedFile(
                rel_path="repo/a.py",
                size=len(f1),
                backend="rclone",
                sha256=hashlib.sha256(f1).hexdigest(),
                rclone_spec="gdrive:repo/a.py",
                rclone_extra_args=["--drive-root-folder-id", "1FolderIdXYZ"],
            ),
            ResolvedFile(
                rel_path="repo/sub/b.py",
                size=len(f2),
                backend="rclone",
                sha256=hashlib.sha256(f2).hexdigest(),
                rclone_spec="gdrive:repo/sub/b.py",
                rclone_extra_args=["--drive-root-folder-id", "1FolderIdXYZ"],
            ),
        ],
    )
    store.create_job("job_rc", "gdrive://1FolderIdXYZ", chunk_size=65536)
    manifest = build_manifest("job_rc", "gdrive://1FolderIdXYZ", resolved, chunk_size=65536)
    store.populate_resolved_job("job_rc", resolved, manifest)

    captured_cmds: list[tuple[str, ...]] = []

    async def fake_exec(*cmd: str, **kwargs: object):
        captured_cmds.append(cmd)
        # Write expected files into destination directory (last arg of rclone copy)
        dest_dir = Path(cmd[-1])
        (dest_dir / "repo").mkdir(parents=True, exist_ok=True)
        (dest_dir / "repo" / "a.py").write_bytes(f1)
        (dest_dir / "repo" / "sub").mkdir(parents=True, exist_ok=True)
        (dest_dir / "repo" / "sub" / "b.py").write_bytes(f2)
        proc = AsyncMock()
        proc.returncode = 0
        proc.communicate = AsyncMock(return_value=(b"", b""))
        return proc

    try:
        async with httpx.AsyncClient() as client:
            pf = Prefetcher(cfg, store, client)
            with patch("asyncio.create_subprocess_exec", side_effect=fake_exec):
                digest = await pf.fetch_chunk("job_rc", -1, 0)
        assert len(captured_cmds) == 1
        assert captured_cmds[0][1] == "copy"
        assert "--files-from-raw" in captured_cmds[0]
        assert captured_cmds[0][-2] == "gdrive:"
        assert digest == hashlib.sha256(f1 + f2).hexdigest()
        assert store.chunk_path("job_rc", -1, 0).read_bytes() == f1 + f2
    finally:
        store.close()

