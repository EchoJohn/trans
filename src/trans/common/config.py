"""Configuration loading for trans-agent (VPS) and trans (client)."""

from __future__ import annotations

import os
import secrets
import sys
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib  # type: ignore[import-not-found]


DEFAULT_CLIENT_DIR = Path.home() / ".trans"
DEFAULT_CLIENT_CONFIG = DEFAULT_CLIENT_DIR / "config.toml"
DEFAULT_AGENT_DIR = Path.home() / ".trans-agent"
DEFAULT_AGENT_CONFIG = DEFAULT_AGENT_DIR / "config.toml"


class AgentConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8443
    token: str = Field(default_factory=lambda: secrets.token_urlsafe(32))
    data_dir: Path = DEFAULT_AGENT_DIR / "data"
    buffer_max_bytes: int = 10 * 1024 * 1024 * 1024  # 10 GiB
    min_free_bytes: int = 3 * 1024 * 1024 * 1024     # 3 GiB
    temp_max_bytes: int = 2 * 1024 * 1024 * 1024     # 2 GiB
    prefetch_concurrency: int = 4
    default_chunk_size: int = 256 * 1024 * 1024      # 256 MiB
    stalled_timeout_seconds: int = 24 * 3600         # 24h
    gc_interval_seconds: int = 300                   # 5m
    long_poll_timeout_seconds: float = 25.0
    max_retries: int = 5
    tls_cert: Path | None = None
    tls_key: Path | None = None
    hf_token: str | None = None
    github_token: str | None = None
    rclone_bin: str = "rclone"

    @property
    def buffer_dir(self) -> Path:
        return self.data_dir / "buffer"

    @property
    def db_path(self) -> Path:
        return self.data_dir / "agent.db"

    @property
    def temp_dir(self) -> Path:
        return self.data_dir / "tmp"

    @classmethod
    def load(cls, path: Path | None = None) -> "AgentConfig":
        cfg_path = path or Path(os.environ.get("TRANS_AGENT_CONFIG", str(DEFAULT_AGENT_CONFIG)))
        data: dict[str, Any] = {}
        if cfg_path.exists():
            with cfg_path.open("rb") as f:
                data = tomllib.load(f)
        # Environment variable overrides
        env_map = {
            "TRANS_AGENT_HOST": ("host", str),
            "TRANS_AGENT_PORT": ("port", int),
            "TRANS_AGENT_TOKEN": ("token", str),
            "TRANS_AGENT_DATA_DIR": ("data_dir", Path),
            "TRANS_AGENT_BUFFER_MAX_BYTES": ("buffer_max_bytes", int),
            "TRANS_AGENT_MIN_FREE_BYTES": ("min_free_bytes", int),
            "TRANS_AGENT_PREFETCH_CONCURRENCY": ("prefetch_concurrency", int),
            "HF_TOKEN": ("hf_token", str),
            "GITHUB_TOKEN": ("github_token", str),
        }
        for env_key, (field_name, caster) in env_map.items():
            val = os.environ.get(env_key)
            if val:
                data[field_name] = caster(val)
        return cls(**data)

    def to_toml(self) -> str:
        lines = [
            f'host = "{self.host}"',
            f"port = {self.port}",
            f'token = "{self.token}"',
            f'data_dir = "{self.data_dir.as_posix()}"',
            f"buffer_max_bytes = {self.buffer_max_bytes}",
            f"min_free_bytes = {self.min_free_bytes}",
            f"temp_max_bytes = {self.temp_max_bytes}",
            f"prefetch_concurrency = {self.prefetch_concurrency}",
            f"default_chunk_size = {self.default_chunk_size}",
            f"stalled_timeout_seconds = {self.stalled_timeout_seconds}",
            f"gc_interval_seconds = {self.gc_interval_seconds}",
            f'rclone_bin = "{self.rclone_bin}"',
        ]
        if self.tls_cert:
            lines.append(f'tls_cert = "{self.tls_cert.as_posix()}"')
        if self.tls_key:
            lines.append(f'tls_key = "{self.tls_key.as_posix()}"')
        if self.hf_token:
            lines.append(f'hf_token = "{self.hf_token}"')
        if self.github_token:
            lines.append(f'github_token = "{self.github_token}"')
        return "\n".join(lines) + "\n"


class ClientConfig(BaseModel):
    server_url: str = "https://127.0.0.1:8443"
    token: str = ""
    tls_fingerprint: str | None = None
    ca_cert: Path | None = None
    insecure: bool = False
    state_dir: Path = DEFAULT_CLIENT_DIR
    concurrency: int = 4
    chunk_size: int = 256 * 1024 * 1024
    hf_mirror_url: str | None = "https://hf-mirror.com"
    try_mirror_first: bool = False
    request_timeout_seconds: float = 60.0

    @property
    def db_path(self) -> Path:
        return self.state_dir / "state.db"

    @classmethod
    def load(cls, path: Path | None = None) -> "ClientConfig":
        cfg_path = path or Path(os.environ.get("TRANS_CONFIG", str(DEFAULT_CLIENT_CONFIG)))
        data: dict[str, Any] = {}
        if cfg_path.exists():
            with cfg_path.open("rb") as f:
                data = tomllib.load(f)
        env_map = {
            "TRANS_SERVER_URL": ("server_url", str),
            "TRANS_TOKEN": ("token", str),
            "TRANS_TLS_FINGERPRINT": ("tls_fingerprint", str),
            "TRANS_CONCURRENCY": ("concurrency", int),
            "TRANS_CHUNK_SIZE": ("chunk_size", int),
            "TRANS_STATE_DIR": ("state_dir", Path),
        }
        for env_key, (field_name, caster) in env_map.items():
            val = os.environ.get(env_key)
            if val:
                data[field_name] = caster(val)
        return cls(**data)

    def to_toml(self) -> str:
        lines = [
            f'server_url = "{self.server_url}"',
            f'token = "{self.token}"',
            f'state_dir = "{self.state_dir.as_posix()}"',
            f"concurrency = {self.concurrency}",
            f"chunk_size = {self.chunk_size}",
            f"try_mirror_first = {'true' if self.try_mirror_first else 'false'}",
            f"insecure = {'true' if self.insecure else 'false'}",
        ]
        if self.tls_fingerprint:
            lines.append(f'tls_fingerprint = "{self.tls_fingerprint}"')
        if self.ca_cert:
            lines.append(f'ca_cert = "{self.ca_cert.as_posix()}"')
        if self.hf_mirror_url:
            lines.append(f'hf_mirror_url = "{self.hf_mirror_url}"')
        return "\n".join(lines) + "\n"


def parse_size(value: str | int) -> int:
    """Parse human-readable size strings like '256M', '10G', '512KB' into bytes."""
    if isinstance(value, int):
        return value
    s = value.strip().upper()
    units = [
        ("TIB", 1024**4), ("TB", 1024**4), ("T", 1024**4),
        ("GIB", 1024**3), ("GB", 1024**3), ("G", 1024**3),
        ("MIB", 1024**2), ("MB", 1024**2), ("M", 1024**2),
        ("KIB", 1024), ("KB", 1024), ("K", 1024),
        ("B", 1),
    ]
    for suffix, mult in units:
        if s.endswith(suffix):
            num = float(s[: -len(suffix)].strip())
            return int(num * mult)
    return int(s)


def format_size(num_bytes: float) -> str:
    """Format byte count for human display."""
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    val = float(num_bytes)
    for unit in units:
        if abs(val) < 1024.0 or unit == units[-1]:
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} TiB"
