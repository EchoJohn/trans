"""rclone-backed resolver for Google Drive (gdrive://) and arbitrary rclone remotes (rclone://)."""

from __future__ import annotations

import asyncio
import json

import httpx

from trans.agent.resolvers.base import BaseResolver, ResolvedFile, ResolvedSource, ResolverError
from trans.common.config import AgentConfig


def parse_rclone_uri(uri: str) -> tuple[str, list[str]]:
    """Convert gdrive:// or rclone:// URI into (rclone_spec, extra_args)."""
    lower = uri.lower()
    if lower.startswith("rclone://"):
        spec = uri[len("rclone://") :]
        if ":" not in spec:
            raise ResolverError(f"rclone URI must include 'remote:path', got: {uri}")
        return spec, []
    if lower.startswith("gdrive://"):
        rest = uri[len("gdrive://") :].strip("/")
        if not rest:
            raise ResolverError(f"Empty gdrive URI: {uri}")
        if ":" in rest:
            # Explicit remote:path, e.g. gdrive://my_gdrive:datasets/imagenet
            return rest, []
        # Treat as Google Drive folder/file ID using default 'gdrive' remote
        return "gdrive:", ["--drive-root-folder-id", rest]
    raise ResolverError(f"Unsupported rclone URI: {uri}")


class RcloneResolver(BaseResolver):
    name = "rclone"

    def can_handle(self, uri: str) -> bool:
        lower = uri.lower()
        return lower.startswith("rclone://") or lower.startswith("gdrive://")

    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        base_spec, extra_args = parse_rclone_uri(uri)
        cmd = [
            config.rclone_bin,
            "lsjson",
            "-R",
            "--files-only",
            "--hash",
            *extra_args,
            base_spec,
        ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as exc:
            raise ResolverError(
                f"rclone binary '{config.rclone_bin}' not found on VPS. Install rclone to use {uri}."
            ) from exc

        stdout, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise ResolverError(
                f"rclone lsjson failed (rc={proc.returncode}): {stderr.decode(errors='replace').strip()}"
            )

        try:
            entries = json.loads(stdout.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ResolverError(f"Failed to parse rclone lsjson output: {exc}") from exc

        files: list[ResolvedFile] = []
        base_clean = base_spec.rstrip("/")
        for item in entries:
            if item.get("IsDir"):
                continue
            rel_path = item["Path"]
            size = int(item.get("Size", -1))
            if size < 0:
                raise ResolverError(f"rclone reported unknown size for {rel_path}")
            hashes = item.get("Hashes") or {}
            sha256 = hashes.get("sha256") or hashes.get("SHA-256")
            # Build exact file spec for `rclone cat`
            if base_clean.endswith(":"):
                file_spec = f"{base_clean}{rel_path}"
            else:
                # If user pointed at a single file, rclone returns Path == basename
                if base_clean.endswith(f"/{rel_path}") or base_clean.endswith(f":{rel_path}"):
                    file_spec = base_clean
                else:
                    file_spec = f"{base_clean}/{rel_path}"
            files.append(
                ResolvedFile(
                    rel_path=rel_path,
                    size=size,
                    backend="rclone",
                    sha256=sha256,
                    supports_range=True,
                    rclone_spec=file_spec,
                    rclone_extra_args=list(extra_args),
                )
            )

        return ResolvedSource(
            source_type="rclone",
            files=files,
        )
