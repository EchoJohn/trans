"""CLI entrypoint for trans (runs on the lab server without root)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Optional

import typer
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)
from rich.table import Table

from trans.client.fetcher import JobRunner
from trans.client.state import ClientStore
from trans.client.transport import DirectHTTPSTransport
from trans.common.config import (
    ClientConfig,
    DEFAULT_CLIENT_CONFIG,
    format_size,
    parse_size,
)
from trans.common.models import CreateJobRequest, Manifest

app = typer.Typer(name="trans", help="Chunked cross-border relay downloader (lab client).")
config_app = typer.Typer(help="Manage ~/.trans/config.toml")
app.add_typer(config_app, name="config")
console = Console()


@config_app.command("init")
def config_init(
    server: str = typer.Option(..., "--server", "-s", help="VPS agent URL, e.g. https://1.2.3.4:8443"),
    token: str = typer.Option(..., "--token", "-t", help="Bearer auth token from trans-agent"),
    tls_fingerprint: Optional[str] = typer.Option(
        None, "--tls-fingerprint", help="Pinned SHA-256 cert fingerprint (sha256:AA:BB:...)"
    ),
    concurrency: int = typer.Option(4, "--concurrency", "-j", help="Parallel chunk connections"),
    chunk_size: str = typer.Option("256M", "--chunk-size", help="Default chunk size (e.g. 256M)"),
    try_mirror_first: bool = typer.Option(
        False, "--mirror/--no-mirror", help="Probe domestic HF mirror before relaying through VPS"
    ),
    output: Path = typer.Option(DEFAULT_CLIENT_CONFIG, "--config", "-c", help="Config file path"),
) -> None:
    """Save client configuration to ~/.trans/config.toml."""
    cfg = ClientConfig(
        server_url=server,
        token=token,
        tls_fingerprint=tls_fingerprint,
        concurrency=concurrency,
        chunk_size=parse_size(chunk_size),
        try_mirror_first=try_mirror_first,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(cfg.to_toml(), encoding="utf-8")
    console.print(f"[green]Saved client config:[/green] {output}")


@config_app.command("show")
def config_show(
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Show active client configuration."""
    cfg = ClientConfig.load(config_path)
    masked = cfg.model_copy(update={"token": (cfg.token[:6] + "...") if cfg.token else "(empty)"})
    console.print(masked.to_toml())


@app.command("health")
def health(
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Check VPS agent connectivity, disk budget, and queue status."""
    cfg = ClientConfig.load(config_path)

    async def _run() -> None:
        transport = DirectHTTPSTransport(cfg)
        try:
            h = await transport.health()
        finally:
            await transport.aclose()
        table = Table(title=f"trans-agent @ {cfg.server_url}")
        table.add_column("Metric", style="cyan")
        table.add_column("Value", style="green")
        table.add_row("Status", f"{h.status} (v{h.version})")
        table.add_row(
            "Buffer Used / Reserved / Max",
            f"{format_size(h.buffer_used_bytes)} / {format_size(h.buffer_reserved_bytes)} / {format_size(h.buffer_max_bytes)}",
        )
        table.add_row(
            "VPS Disk Free / Min Margin",
            f"{format_size(h.disk_free_bytes)} / {format_size(h.min_free_bytes)}",
        )
        table.add_row("Active Jobs", str(h.active_jobs))
        table.add_row("Chunks Ready / Fetching", f"{h.ready_chunks} / {h.fetching_chunks}")
        console.print(table)

    asyncio.run(_run())


@app.command("get")
def get(
    source: str = typer.Argument(..., help="Source URI (hf://, hf-ds://, gh://, gh-release://, gdrive://, rclone://, https://)"),
    output: Path = typer.Option(Path("."), "--output", "-o", help="Destination directory"),
    revision: Optional[str] = typer.Option(None, "--rev", help="Branch, tag, or commit"),
    include: list[str] = typer.Option([], "--include", help="Glob patterns to include (repeatable)"),
    exclude: list[str] = typer.Option([], "--exclude", help="Glob patterns to exclude (repeatable)"),
    chunk_size: Optional[str] = typer.Option(None, "--chunk-size", help="Override chunk size (e.g. 128M)"),
    concurrency: Optional[int] = typer.Option(None, "--concurrency", "-j", help="Parallel chunk connections"),
    layout: str = typer.Option("dir", "--layout", help="Output layout: 'dir' or 'hf-cache'"),
    mirror: Optional[bool] = typer.Option(None, "--mirror/--no-mirror", help="Try domestic HF mirror first"),
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Submit a download job to the VPS agent and pull chunks to local disk."""
    cfg = ClientConfig.load(config_path)
    eff_chunk_size = parse_size(chunk_size) if chunk_size else cfg.chunk_size

    async def _run() -> None:
        store = ClientStore(cfg.db_path)
        transport = DirectHTTPSTransport(cfg)
        try:
            req = CreateJobRequest(
                source=source,
                revision=revision,
                include=include,
                exclude=exclude,
                chunk_size=eff_chunk_size,
            )
            with console.status(f"Submitting & resolving {source} on VPS..."):
                summary = await transport.create_job(req)
                console.print(f"[cyan]Job ID:[/cyan] [bold]{summary.job_id}[/bold]")
                manifest = await transport.wait_manifest(summary.job_id)

            console.print(
                f"[green]Resolved:[/green] {len(manifest.files)} file(s), "
                f"{len(manifest.chunks)} chunk(s), total [bold]{format_size(manifest.total_size)}[/bold]"
                + (f" (rev {manifest.resolved_revision[:12]})" if manifest.resolved_revision else "")
            )
            await _run_with_progress(
                cfg=cfg,
                store=store,
                transport=transport,
                manifest=manifest,
                output_dir=output,
                layout=layout,
                concurrency=concurrency,
                try_mirror_first=mirror,
            )
        finally:
            await transport.aclose()
            store.close()

    asyncio.run(_run())


@app.command("resume")
def resume(
    job_id: str = typer.Argument(..., help="Job ID to resume"),
    output: Optional[Path] = typer.Option(None, "--output", "-o", help="Output dir (if not stored locally)"),
    concurrency: Optional[int] = typer.Option(None, "--concurrency", "-j", help="Parallel chunk connections"),
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Resume an interrupted job from local state."""
    cfg = ClientConfig.load(config_path)

    async def _run() -> None:
        store = ClientStore(cfg.db_path)
        transport = DirectHTTPSTransport(cfg)
        try:
            local = store.get_job(job_id)
            if local:
                manifest = Manifest.model_validate_json(local["manifest_json"])
                out_dir = output or Path(local["output_dir"])
                layout = local["layout"]
            else:
                if output is None:
                    console.print(
                        "[red]Job not found in local state; pass --output <dir> to fetch manifest from VPS.[/red]"
                    )
                    raise typer.Exit(1)
                manifest = await transport.wait_manifest(job_id)
                out_dir = output
                layout = "dir"

            console.print(
                f"[cyan]Resuming job {job_id}:[/cyan] {manifest.source_uri} -> {out_dir}"
            )
            await _run_with_progress(
                cfg=cfg,
                store=store,
                transport=transport,
                manifest=manifest,
                output_dir=out_dir,
                layout=layout,
                concurrency=concurrency,
                try_mirror_first=False,
            )
        finally:
            await transport.aclose()
            store.close()

    asyncio.run(_run())


@app.command("ls")
def list_jobs(
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """List jobs on the VPS agent."""
    cfg = ClientConfig.load(config_path)

    async def _run() -> None:
        transport = DirectHTTPSTransport(cfg)
        try:
            jobs = await transport.list_jobs()
        finally:
            await transport.aclose()
        table = Table(title="VPS Jobs")
        table.add_column("Job ID", style="bold cyan")
        table.add_column("Status")
        table.add_column("Progress")
        table.add_column("Size")
        table.add_column("Source")
        for j in jobs:
            prog = f"{j.chunks_acked}/{j.total_chunks} acked ({j.chunks_ready} ready)"
            table.add_row(j.job_id, j.status.value, prog, format_size(j.total_size), j.source_uri)
        console.print(table)

    asyncio.run(_run())


@app.command("status")
def job_status(
    job_id: str = typer.Argument(..., help="Job ID"),
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Show detailed status of a job on the VPS agent."""
    cfg = ClientConfig.load(config_path)

    async def _run() -> None:
        transport = DirectHTTPSTransport(cfg)
        try:
            j = await transport.get_job(job_id)
        finally:
            await transport.aclose()
        console.print(j.model_dump_json(indent=2))

    asyncio.run(_run())


@app.command("cancel")
def cancel_job(
    job_id: str = typer.Argument(..., help="Job ID to cancel"),
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Config file path"),
) -> None:
    """Cancel a job on the VPS agent and free its buffered chunks."""
    cfg = ClientConfig.load(config_path)

    async def _run() -> None:
        transport = DirectHTTPSTransport(cfg)
        try:
            await transport.cancel_job(job_id)
        finally:
            await transport.aclose()
        console.print(f"[yellow]Cancelled job {job_id}[/yellow]")

    asyncio.run(_run())


async def _run_with_progress(
    *,
    cfg: ClientConfig,
    store: ClientStore,
    transport: DirectHTTPSTransport,
    manifest: Manifest,
    output_dir: Path,
    layout: str,
    concurrency: int | None,
    try_mirror_first: bool | None,
) -> None:
    runner = JobRunner(cfg, store, transport)
    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        BarColumn(),
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        console=console,
    ) as progress:
        task_id = progress.add_task(f"Job {manifest.job_id}", total=max(1, manifest.total_size))

        def on_bytes(delta: int) -> None:
            progress.update(task_id, advance=delta)

        def on_status(msg: str) -> None:
            progress.update(task_id, description=msg)

        dest = await runner.run_job(
            manifest,
            output_dir,
            layout=layout,
            concurrency=concurrency,
            try_mirror_first=try_mirror_first,
            on_progress=on_bytes,
            on_status=on_status,
        )
        progress.update(task_id, completed=max(1, manifest.total_size))

    console.print(f"[bold green]Done![/bold green] Saved to {dest}")


if __name__ == "__main__":
    app()
