"""CLI smoke tests for trans-agent and trans."""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from trans.agent.cli import app as agent_app
from trans.client.cli import app as client_app
from trans.common.config import AgentConfig, ClientConfig

runner = CliRunner()


def test_agent_init_config_and_client_config(tmp_path: Path) -> None:
    agent_cfg_path = tmp_path / "agent" / "config.toml"
    res = runner.invoke(
        agent_app,
        [
            "init-config",
            "--config",
            str(agent_cfg_path),
            "--public-host",
            "127.0.0.1",
            "--port",
            "9443",
            "--buffer-max",
            "5G",
            "--min-free",
            "1G",
        ],
    )
    assert res.exit_code == 0, res.output
    assert agent_cfg_path.exists()
    acfg = AgentConfig.load(agent_cfg_path)
    assert acfg.port == 9443
    assert acfg.buffer_max_bytes == 5 * 1024**3
    assert acfg.tls_cert and acfg.tls_cert.exists()
    assert acfg.tls_key and acfg.tls_key.exists()

    client_cfg_path = tmp_path / "client" / "config.toml"
    res2 = runner.invoke(
        client_app,
        [
            "config",
            "init",
            "--config",
            str(client_cfg_path),
            "--server",
            "https://127.0.0.1:9443",
            "--token",
            acfg.token,
            "--concurrency",
            "6",
            "--chunk-size",
            "128M",
        ],
    )
    assert res2.exit_code == 0, res2.output
    ccfg = ClientConfig.load(client_cfg_path)
    assert ccfg.server_url == "https://127.0.0.1:9443"
    assert ccfg.token == acfg.token
    assert ccfg.concurrency == 6
    assert ccfg.chunk_size == 128 * 1024 * 1024

    res3 = runner.invoke(client_app, ["config", "show", "--config", str(client_cfg_path)])
    assert res3.exit_code == 0, res3.output
    assert "https://127.0.0.1:9443" in res3.output
