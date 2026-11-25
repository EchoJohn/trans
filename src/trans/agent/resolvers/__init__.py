"""Resolver registry factory."""

from __future__ import annotations

from trans.agent.resolvers.base import (
    BaseResolver,
    ResolvedFile,
    ResolvedSource,
    ResolverError,
    ResolverRegistry,
)
from trans.agent.resolvers.github import GitHubResolver
from trans.agent.resolvers.hf import HuggingFaceResolver
from trans.agent.resolvers.http import HttpResolver
from trans.agent.resolvers.rclone import RcloneResolver


def create_default_registry() -> ResolverRegistry:
    return ResolverRegistry(
        [
            HuggingFaceResolver(),
            GitHubResolver(),
            RcloneResolver(),
            HttpResolver(),
        ]
    )


__all__ = [
    "BaseResolver",
    "GitHubResolver",
    "HttpResolver",
    "HuggingFaceResolver",
    "RcloneResolver",
    "ResolvedFile",
    "ResolvedSource",
    "ResolverError",
    "ResolverRegistry",
    "create_default_registry",
]
