"""CLI entrypoint for trans-agent (runs on the overseas VPS)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

import typer
import uvicorn
from rich.console import Console

from trans.agent.api import create_app
from trans.common.config import AgentConfig, DEFAULT_AGENT_CONFIG, DEFAULT_AGENT_DIR, parse_size
from trans.common.tls import cert_file_fingerprint, generate_self_signed_cert

app = typer.Typer(name="trans-agent", help="VPS relay agent for trans.")
console = Console()


@app.command("init-config")
def init_config(
    output: Path = typer.Option(DEFAULT_AGENT_CONFIG, "--config", "-c", help="Config file path"),
    host: str = typer.Option("0.0.0.0", help="Bind address"),
    port: int = typer.Option(8443, help="Listen port"),
    public_host: str = typer.Option(
        "127.0.0.1", "--public-host", help="VPS public IP or domain for TLS SAN"
    ),
    buffer_max: str = typer.Option("10G", help="Max chunk buffer budget (e.g. 10G)"),
    min_free: str = typer.Option("3G", help="Minimum free disk safety margin (e.g. 3G)"),
    with_tls: bool = typer.Option(True, help="Generate a self-signed TLS certificate"),
    force: bool = typer.Option(False, help="Overwrite existing config"),
) -> None:
    """Initialize trans-agent config.toml, random token, and optional self-signed TLS cert."""
    if output.exists() and not force:
        console.print(f"[red]Config already exists:[/red] {output} (pass --force to overwrite)")
        raise typer.Exit(1)

    cert_path: Path | None = None
    key_path: Path | None = None
    fp: str | None = None
    if with_tls:
        cert_dir = output.parent / "certs"
        cert_path = cert_dir / "server.crt"
        key_path = cert_dir / "server.key"
        fp = generate_self_signed_cert(cert_path, key_path, hosts=[public_host, "127.0.0.1", "localhost"])

    cfg = AgentConfig(
        host=host,
        port=port,
        data_dir=output.parent / "data",
        buffer_max_bytes=parse_size(buffer_max),
        min_free_bytes=parse_size(min_free),
        tls_cert=cert_path,
        tls_key=key_path,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(cfg.to_toml(), encoding="utf-8")

    console.print(f"[green]Wrote agent config:[/green] {output}")
    console.print(f"[bold]Token:[/bold] {cfg.token}")
    scheme = "https" if with_tls else "http"
    if fp:
        console.print(f"[bold]TLS Fingerprint:[/bold] {fp}")
    console.print("\n[cyan]Configure your lab client with:[/cyan]")
    fp_flag = f' --tls-fingerprint "{fp}"' if fp else ""
    console.print(
        f'  trans config init --server "{scheme}://{public_host}:{port}" --token "{cfg.token}"{fp_flag}'
    )


@app.command("gen-cert")
def gen_cert(
    hosts: list[str] = typer.Option(
        ["127.0.0.1", "localhost"], "--host", "-H", help="VPS public IP or domain (repeatable)"
    ),
    cert_path: Path = typer.Option(DEFAULT_AGENT_DIR / "certs" / "server.crt", help="Cert PEM path"),
    key_path: Path = typer.Option(DEFAULT_AGENT_DIR / "certs" / "server.key", help="Key PEM path"),
) -> None:
    """Generate a self-signed TLS certificate and print its SHA-256 fingerprint."""
    fp = generate_self_signed_cert(cert_path, key_path, hosts=hosts)
    console.print(f"[green]Generated TLS cert:[/green] {cert_path}")
    console.print(f"[green]Generated TLS key:[/green]  {key_path}")
    console.print(f"[bold]SHA-256 Fingerprint:[/bold] {fp}")


@app.command("run")
def run(
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Path to config.toml"),
    host: Optional[str] = typer.Option(None, help="Override bind host"),
    port: Optional[int] = typer.Option(None, help="Override listen port"),
    no_tls: bool = typer.Option(False, "--no-tls", help="Disable TLS (e.g. behind Caddy/Nginx)"),
    log_level: str = typer.Option("info", help="Log level"),
) -> None:
    """Start the trans-agent HTTPS server."""
    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    cfg = AgentConfig.load(config_path)
    if host:
        cfg.host = host
    if port:
        cfg.port = port

    ssl_certfile: str | None = None
    ssl_keyfile: str | None = None
    if not no_tls and cfg.tls_cert and cfg.tls_key:
        ssl_certfile = str(cfg.tls_cert)
        ssl_keyfile = str(cfg.tls_key)
        console.print(
            f"[green]TLS enabled.[/green] Fingerprint: [bold]{cert_file_fingerprint(cfg.tls_cert)}[/bold]"
        )
    elif not no_tls:
        console.print(
            "[yellow]Warning:[/yellow] No tls_cert/tls_key configured; serving plain HTTP. "
            "Run 'trans-agent init-config' or 'trans-agent gen-cert' for HTTPS."
        )

    fastapi_app = create_app(cfg)
    uvicorn.run(
        fastapi_app,
        host=cfg.host,
        port=cfg.port,
        ssl_certfile=ssl_certfile,
        ssl_keyfile=ssl_keyfile,
        timeout_keep_alive=60,
        log_level=log_level.lower(),
    )


if __name__ == "__main__":
    app()
