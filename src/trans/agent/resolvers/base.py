"""Resolver interfaces, filtering, path sanitization, and registry."""

from __future__ import annotations

import fnmatch
import posixpath
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Literal

import httpx

from trans.common.config import AgentConfig


class ResolverError(Exception):
    """Raised when a source URI cannot be resolved."""


def sanitize_rel_path(path: str) -> str:
    """Normalize a relative file path and reject traversal attempts."""
    p = path.replace("\\", "/").lstrip("/")
    norm = posixpath.normpath(p)
    if norm in ("", ".", "..") or norm.startswith("../") or "/../" in norm:
        raise ResolverError(f"Unsafe relative path from origin: {path!r}")
    return norm


def matches_patterns(rel_path: str, patterns: list[str]) -> bool:
    """Match a relative path against glob patterns (full path or basename)."""
    basename = posixpath.basename(rel_path)
    for pat in patterns:
        if fnmatch.fnmatch(rel_path, pat) or fnmatch.fnmatch(basename, pat):
            return True
    return False


def filter_files(
    files: list[ResolvedFile],
    include: list[str],
    exclude: list[str],
) -> list[ResolvedFile]:
    result: list[ResolvedFile] = []
    for f in files:
        if include and not matches_patterns(f.rel_path, include):
            continue
        if exclude and matches_patterns(f.rel_path, exclude):
            continue
        result.append(f)
    return result


@dataclass
class ResolvedFile:
    rel_path: str
    size: int
    backend: Literal["http", "rclone"] = "http"
    url: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    sha256: str | None = None
    etag: str | None = None
    supports_range: bool = True
    rclone_spec: str | None = None
    rclone_extra_args: list[str] = field(default_factory=list)


@dataclass
class ResolvedSource:
    source_type: str
    files: list[ResolvedFile]
    repo_id: str | None = None
    repo_type: Literal["model", "dataset", "space"] | None = None
    requested_revision: str | None = None
    resolved_revision: str | None = None


class BaseResolver(ABC):
    name: str = "base"

    @abstractmethod
    def can_handle(self, uri: str) -> bool:
        """Return True if this resolver handles the given URI."""

    @abstractmethod
    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        """Resolve URI into a list of files with known sizes."""


class ResolverRegistry:
    def __init__(self, resolvers: list[BaseResolver] | None = None) -> None:
        self._resolvers: list[BaseResolver] = resolvers or []

    def register(self, resolver: BaseResolver) -> None:
        self._resolvers.append(resolver)

    def get_resolver(self, uri: str) -> BaseResolver:
        for r in self._resolvers:
            if r.can_handle(uri):
                return r
        raise ResolverError(f"No resolver supports URI: {uri}")

    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        include: list[str],
        exclude: list[str],
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        resolver = self.get_resolver(uri)
        resolved = await resolver.resolve(
            uri, revision=revision, config=config, http_client=http_client
        )
        # Sanitize all paths and deduplicate check
        seen: set[str] = set()
        cleaned: list[ResolvedFile] = []
        for f in resolved.files:
            f.rel_path = sanitize_rel_path(f.rel_path)
            if f.rel_path in seen:
                continue
            seen.add(f.rel_path)
            cleaned.append(f)
        filtered = filter_files(cleaned, include, exclude)
        if not filtered:
            raise ResolverError(f"No files matched for {uri} (include={include}, exclude={exclude})")
        resolved.files = filtered
        return resolved
