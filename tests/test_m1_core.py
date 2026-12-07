"""End-to-end M1 tests: budget sliding window, non-Range, crash/resume, NACK, TLS pinning, auth, GC."""

from __future__ import annotations

import asyncio
import hashlib
import os
import ssl
from pathlib import Path

import httpx
import pytest

from tests.conftest import start_agent
from trans.client.fetcher import JobRunner
from trans.client.state import ClientStore
from trans.client.transport import DirectHTTPSTransport, TransportError
from trans.common.config import ClientConfig
from trans.common.models import ChunkStatus, CreateJobRequest, JobStatus
from trans.common.tls import generate_self_signed_cert


async def test_m1_range_file_exceeding_disk_budget(tmp_path: Path, origin_server) -> None:
    """File (384 KiB) is 6x larger than VPS buffer budget (64 KiB, chunk=32 KiB)."""
    origin, state = origin_server
    payload = os.urandom(384 * 1024 + 123)  # non-multiple of chunk size
    state.files["big.bin"] = payload

    chunk_size = 32 * 1024
    budget = 64 * 1024  # Only 2 chunks fit in VPS buffer at once!
    agent_srv, agent_cfg, agent_app = start_agent(
        tmp_path, origin.url, buffer_max_bytes=budget
    )
    max_observed_buffer_bytes = 0
    stop_monitor = asyncio.Event()

    async def monitor_budget() -> None:
        nonlocal max_observed_buffer_bytes
        while not stop_monitor.is_set():
            if agent_cfg.buffer_dir.exists():
                total = 0
                for p in agent_cfg.buffer_dir.rglob("*.bin"):
                    try:
                        total += p.stat().st_size
                    except FileNotFoundError:
                        pass
                max_observed_buffer_bytes = max(max_observed_buffer_bytes, total)
            await asyncio.sleep(0.01)

    monitor_task = asyncio.create_task(monitor_budget())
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
            CreateJobRequest(source=f"{origin.url}/range/big.bin", chunk_size=chunk_size)
        )
        manifest = await transport.wait_manifest(summary.job_id)
        assert len(manifest.chunks) == 13  # ceil((384K+123) / 32K)

        out_dir = tmp_path / "out"
        runner = JobRunner(client_cfg, store, transport)
        await runner.run_job(manifest, out_dir)

        stop_monitor.set()
        await monitor_task

        # Verify assembled file matches byte-for-byte
        out_file = out_dir / "big.bin"
        assert out_file.exists()
        assert out_file.read_bytes() == payload

        # Verify VPS buffer never exceeded budget and is completely cleaned up after completion
        assert max_observed_buffer_bytes <= budget
        assert list(agent_cfg.buffer_dir.rglob("*.bin")) == []
        final_job = await transport.get_job(summary.job_id)
        assert final_job.status == JobStatus.COMPLETED
        assert final_job.chunks_acked == 13
    finally:
        stop_monitor.set()
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m1_non_range_origin_streaming_with_budget(tmp_path: Path, origin_server) -> None:
    """Origin does not support Range; VPS streams sequentially with budget backpressure."""
    origin, state = origin_server
    payload = os.urandom(200 * 1024 + 77)
    state.files["stream.tar"] = payload

    chunk_size = 32 * 1024
    agent_srv, agent_cfg, _ = start_agent(
        tmp_path, origin.url, buffer_max_bytes=64 * 1024
    )
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=2,
        chunk_size=chunk_size,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        summary = await transport.create_job(
            CreateJobRequest(source=f"{origin.url}/norange/stream.tar", chunk_size=chunk_size)
        )
        manifest = await transport.wait_manifest(summary.job_id)
        assert manifest.files[0].supports_range is False

        out_dir = tmp_path / "out"
        await JobRunner(client_cfg, store, transport).run_job(manifest, out_dir)
        assert (out_dir / "stream.tar").read_bytes() == payload
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m1_client_and_agent_restart_resume(tmp_path: Path, origin_server) -> None:
    """Simulate both VPS agent restart and client crash (with partial chunkpart & unacked chunk)."""
    origin, state = origin_server
    payload = os.urandom(160 * 1024)
    state.files["resume.bin"] = payload
    chunk_size = 32 * 1024

    agent_srv, agent_cfg, agent_app = start_agent(
        tmp_path, origin.url, buffer_max_bytes=256 * 1024
    )
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=2,
        chunk_size=chunk_size,
    )
    out_dir = tmp_path / "out"
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)

    try:
        summary = await transport.create_job(
            CreateJobRequest(source=f"{origin.url}/range/resume.bin", chunk_size=chunk_size)
        )
        manifest = await transport.wait_manifest(summary.job_id)
        store.register_job(manifest, out_dir)

        # Download chunk 0 completely, write to disk, ACK it
        stage_dir = client_cfg.state_dir / "staging" / summary.job_id
        stage_dir.mkdir(parents=True, exist_ok=True)
        ch0_stage = stage_dir / "0_0.chunkpart"
        await transport.download_chunk_to_file(
            summary.job_id, 0, 0, ch0_stage, expected_length=chunk_size
        )
        from trans.client.assembler import FileAssembler

        asm = FileAssembler(manifest, out_dir)
        asm.prepare_file(0)
        asm.write_slice_from_file(0, 0, ch0_stage)
        store.set_chunk_status(summary.job_id, 0, 0, "written")
        await transport.ack_chunk(summary.job_id, 0, 0)
        store.set_chunk_status(summary.job_id, 0, 0, "acked")
        ch0_stage.unlink()

        # Simulate chunk 1 written locally BEFORE crash, but ACK never reached VPS!
        ch1_stage = stage_dir / "0_1.chunkpart"
        await transport.download_chunk_to_file(
            summary.job_id, 0, 1, ch1_stage, expected_length=chunk_size
        )
        asm.write_slice_from_file(0, chunk_size, ch1_stage)
        store.set_chunk_status(summary.job_id, 0, 1, "written")
        ch1_stage.unlink()

        # Simulate chunk 2 partially downloaded (first 10 KiB) in staging -> tests Range resume!
        ch2_stage = stage_dir / "0_2.chunkpart"
        ch2_stage.write_bytes(payload[2 * chunk_size : 2 * chunk_size + 10 * 1024])

        # Now STOP the VPS agent to simulate a VPS reboot!
        await transport.aclose()
        agent_srv.stop()

        # Restart VPS agent on the exact same data_dir and port
        agent_srv, agent_cfg, agent_app = start_agent(
            tmp_path,
            origin.url,
            buffer_max_bytes=256 * 1024,
            port=agent_cfg.port,
            token=agent_cfg.token,
        )
        transport = DirectHTTPSTransport(client_cfg)

        # Resume job from client local state
        await JobRunner(client_cfg, store, transport).run_job(manifest, out_dir)
        assert (out_dir / "resume.bin").read_bytes() == payload
        final_job = await transport.get_job(summary.job_id)
        assert final_job.status == JobStatus.COMPLETED
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m1_corrupted_chunk_triggers_nack_and_refetch(tmp_path: Path, origin_server) -> None:
    """If a buffered chunk on VPS gets corrupted, client detects SHA-256 mismatch, NACKs, and recovers."""
    origin, state = origin_server
    payload = os.urandom(64 * 1024)
    state.files["verify.bin"] = payload
    chunk_size = 32 * 1024

    agent_srv, agent_cfg, agent_app = start_agent(
        tmp_path, origin.url, buffer_max_bytes=128 * 1024
    )
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=1,
        chunk_size=chunk_size,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        summary = await transport.create_job(
            CreateJobRequest(source=f"{origin.url}/range/verify.bin", chunk_size=chunk_size)
        )
        manifest = await transport.wait_manifest(summary.job_id)

        # Wait until chunk 0 is READY on VPS, then corrupt its .bin file on disk!
        ch0_path = agent_cfg.buffer_dir / summary.job_id / "0_0.bin"
        for _ in range(100):
            ch = agent_app.state.store.get_chunk(summary.job_id, 0, 0)
            if ch and ch["status"] == ChunkStatus.READY.value and ch0_path.exists():
                break
            await asyncio.sleep(0.05)
        assert ch0_path.exists()
        corrupted = bytearray(ch0_path.read_bytes())
        corrupted[0] ^= 0xFF
        ch0_path.write_bytes(bytes(corrupted))

        out_dir = tmp_path / "out"
        await JobRunner(client_cfg, store, transport).run_job(manifest, out_dir)
        assert (out_dir / "verify.bin").read_bytes() == payload
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m1_tls_fingerprint_pinning_and_auth(tmp_path: Path, origin_server) -> None:
    """Verify real HTTPS + SHA-256 certificate fingerprint pinning + Bearer token auth."""
    origin, state = origin_server
    payload = b"hello secure cross-border world!" * 1000
    state.files["secret.txt"] = payload

    cert_path = tmp_path / "certs" / "server.crt"
    key_path = tmp_path / "certs" / "server.key"
    fp = generate_self_signed_cert(cert_path, key_path, hosts=["127.0.0.1", "localhost"])

    agent_srv, agent_cfg, _ = start_agent(
        tmp_path,
        origin.url,
        buffer_max_bytes=128 * 1024,
        tls_cert=cert_path,
        tls_key=key_path,
    )
    try:
        # 1. Valid fingerprint + valid token succeeds
        good_cfg = ClientConfig(
            server_url=agent_srv.url,
            token=agent_cfg.token,
            tls_fingerprint=fp,
            state_dir=tmp_path / "c1",
            chunk_size=16 * 1024,
        )
        t_good = DirectHTTPSTransport(good_cfg)
        try:
            health = await t_good.health()
            assert health.status == "ok"
            summary = await t_good.create_job(
                CreateJobRequest(source=f"{origin.url}/range/secret.txt", chunk_size=16 * 1024)
            )
            manifest = await t_good.wait_manifest(summary.job_id)
            store = ClientStore(good_cfg.db_path)
            try:
                await JobRunner(good_cfg, store, t_good).run_job(manifest, tmp_path / "out_tls")
            finally:
                store.close()
            assert (tmp_path / "out_tls" / "secret.txt").read_bytes() == payload
        finally:
            await t_good.aclose()

        # 2. Wrong fingerprint is rejected with SSLError!
        wrong_fp = "sha256:" + "00:" * 31 + "00"
        bad_fp_cfg = ClientConfig(
            server_url=agent_srv.url,
            token=agent_cfg.token,
            tls_fingerprint=wrong_fp,
        )
        t_bad_fp = DirectHTTPSTransport(bad_fp_cfg)
        try:
            with pytest.raises((ssl.SSLError, httpx.HTTPError)):
                await t_bad_fp.health()
        finally:
            await t_bad_fp.aclose()

        # 3. Wrong Bearer token is rejected with 403!
        bad_tok_cfg = ClientConfig(
            server_url=agent_srv.url,
            token="wrong-token",
            tls_fingerprint=fp,
        )
        t_bad_tok = DirectHTTPSTransport(bad_tok_cfg)
        try:
            with pytest.raises(TransportError, match="403"):
                await t_bad_tok.health()
        finally:
            await t_bad_tok.aclose()
    finally:
        agent_srv.stop()


async def test_m1_flaky_origin_retry_and_gc_stalled(tmp_path: Path, origin_server) -> None:
    """Transient 503 errors from origin are retried automatically; GC stalls inactive jobs."""
    origin, state = origin_server
    payload = os.urandom(40 * 1024)
    state.files["flaky.bin"] = payload
    state.flaky_failures_left["flaky.bin"] = 2

    agent_srv, agent_cfg, agent_app = start_agent(
        tmp_path, origin.url, buffer_max_bytes=128 * 1024, stalled_timeout_seconds=0
    )
    client_cfg = ClientConfig(
        server_url=agent_srv.url,
        token=agent_cfg.token,
        state_dir=tmp_path / "client_state",
        concurrency=1,
        chunk_size=20 * 1024,
    )
    store = ClientStore(client_cfg.db_path)
    transport = DirectHTTPSTransport(client_cfg)
    try:
        summary = await transport.create_job(
            CreateJobRequest(source=f"{origin.url}/flaky/flaky.bin", chunk_size=20 * 1024)
        )
        manifest = await transport.wait_manifest(summary.job_id)
        out_dir = tmp_path / "out"
        await JobRunner(client_cfg, store, transport).run_job(manifest, out_dir)
        assert (out_dir / "flaky.bin").read_bytes() == payload

        # Create a second job and leave it idle -> trigger GC -> gets marked STALLED & buffer freed
        s2 = await transport.create_job(
            CreateJobRequest(source=f"{origin.url}/range/flaky.bin", chunk_size=20 * 1024)
        )
        await transport.wait_manifest(s2.job_id)
        await asyncio.sleep(0.2)
        res = await agent_app.state.gc.run_once()
        assert res["stalled_jobs"] >= 1
        j2 = await transport.get_job(s2.job_id)
        assert j2.status == JobStatus.STALLED
        assert not (agent_cfg.buffer_dir / s2.job_id).exists()
    finally:
        await transport.aclose()
        store.close()
        agent_srv.stop()


async def test_m1_control_requests_retry_on_remote_protocol_error() -> None:
    """Control endpoints (health, ack, etc.) retry automatically on RemoteProtocolError and ConnectTimeout."""
    attempts = 0

    class FlakyClient:
        async def request(self, method: str, url: str, **kwargs: object) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise httpx.RemoteProtocolError("Server disconnected without sending a response.")
            if attempts == 2:
                raise httpx.ConnectTimeout("timed out")
            return httpx.Response(200, json={"acked": True, "job_completed": False})

        async def aclose(self) -> None:
            pass

    cfg = ClientConfig(server_url="https://127.0.0.1:8443", token="t")
    transport = DirectHTTPSTransport(cfg, http_client=FlakyClient())  # type: ignore[arg-type]
    completed = await transport.ack_chunk("job1", 0, 0)
    assert completed is False
    assert attempts == 3

