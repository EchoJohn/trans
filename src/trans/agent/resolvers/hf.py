"""HuggingFace models, datasets, and spaces resolver."""

from __future__ import annotations

import re
from typing import Literal
from urllib.parse import quote

import httpx

from trans.agent.resolvers.base import BaseResolver, ResolvedFile, ResolvedSource, ResolverError
from trans.common.config import AgentConfig

_LINK_NEXT_RE = re.compile(r'<([^>]+)>;\s*rel="next"')

HF_ENDPOINT = "https://huggingface.co"


def parse_hf_uri(uri: str) -> tuple[Literal["model", "dataset", "space"], str, str | None]:
    """Parse hf://org/repo[@rev], hf-ds://org/ds[@rev], hf-dataset://..., hf-space://..."""
    lower = uri.lower()
    if lower.startswith("hf://"):
        repo_type: Literal["model", "dataset", "space"] = "model"
        rest = uri[len("hf://") :]
    elif lower.startswith("hf-model://"):
        repo_type = "model"
        rest = uri[len("hf-model://") :]
    elif lower.startswith("hf-ds://"):
        repo_type = "dataset"
        rest = uri[len("hf-ds://") :]
    elif lower.startswith("hf-dataset://"):
        repo_type = "dataset"
        rest = uri[len("hf-dataset://") :]
    elif lower.startswith("hf-space://"):
        repo_type = "space"
        rest = uri[len("hf-space://") :]
    else:
        raise ResolverError(f"Unsupported HF URI: {uri}")

    rest = rest.strip("/")
    rev: str | None = None
    if "@" in rest:
        rest, rev = rest.rsplit("@", 1)
    if not rest:
        raise ResolverError(f"Empty HuggingFace repo id in {uri}")
    return repo_type, rest, rev


class HuggingFaceResolver(BaseResolver):
    name = "hf"

    def __init__(self, endpoint: str = HF_ENDPOINT) -> None:
        self.endpoint = endpoint.rstrip("/")

    def can_handle(self, uri: str) -> bool:
        lower = uri.lower()
        return lower.startswith(
            ("hf://", "hf-model://", "hf-ds://", "hf-dataset://", "hf-space://")
        )

    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        repo_type, repo_id, uri_rev = parse_hf_uri(uri)
        req_rev = revision or uri_rev or "main"

        api_plural = {"model": "models", "dataset": "datasets", "space": "spaces"}[repo_type]
        resolve_prefix = {"model": "", "dataset": "datasets/", "space": "spaces/"}[repo_type]

        auth_headers: dict[str, str] = {}
        if config.hf_token:
            auth_headers["Authorization"] = f"Bearer {config.hf_token}"

        # 1. Pin revision to exact commit SHA
        rev_url = f"{self.endpoint}/api/{api_plural}/{repo_id}/revision/{quote(req_rev, safe='')}"
        try:
            resp = await http_client.get(rev_url, headers=auth_headers, follow_redirects=True)
        except httpx.HTTPError as exc:
            raise ResolverError(f"Failed to query HF API for {repo_id}: {exc}") from exc

        if resp.status_code == 401 or resp.status_code == 403:
            raise ResolverError(
                f"Access denied ({resp.status_code}) for HF {repo_type} '{repo_id}'. "
                "Configure hf_token / HF_TOKEN on the VPS agent."
            )
        if resp.status_code == 404:
            raise ResolverError(f"HF {repo_type} '{repo_id}' (rev={req_rev}) not found.")
        if resp.status_code >= 400:
            raise ResolverError(f"HF API error {resp.status_code}: {resp.text[:200]}")

        meta = resp.json()
        commit_sha = meta.get("sha") or req_rev

        # 2. Recursively list files at pinned commit (with Link pagination)
        files: list[ResolvedFile] = []
        next_url: str | None = (
            f"{self.endpoint}/api/{api_plural}/{repo_id}/tree/{commit_sha}?recursive=1"
        )
        while next_url:
            try:
                tree_resp = await http_client.get(
                    next_url, headers=auth_headers, follow_redirects=True
                )
            except httpx.HTTPError as exc:
                raise ResolverError(f"Failed to list HF tree for {repo_id}: {exc}") from exc
            if tree_resp.status_code >= 400:
                raise ResolverError(
                    f"HF tree API error {tree_resp.status_code}: {tree_resp.text[:200]}"
                )
            items = tree_resp.json()
            for item in items:
                if item.get("type") != "file":
                    continue
                rel_path = item["path"]
                lfs = item.get("lfs")
                if isinstance(lfs, dict) and lfs.get("size") is not None:
                    size = int(lfs["size"])
                    sha256 = lfs.get("oid")
                else:
                    size = int(item.get("size", 0))
                    sha256 = None
                etag = item.get("oid")
                dl_url = (
                    f"{self.endpoint}/{resolve_prefix}{repo_id}/resolve/"
                    f"{commit_sha}/{quote(rel_path, safe='/')}"
                )
                files.append(
                    ResolvedFile(
                        rel_path=rel_path,
                        size=size,
                        backend="http",
                        url=dl_url,
                        headers=dict(auth_headers),
                        sha256=sha256,
                        etag=etag,
                        supports_range=True,
                    )
                )

            link_header = tree_resp.headers.get("link", "")
            m = _LINK_NEXT_RE.search(link_header)
            next_url = m.group(1) if m else None

        return ResolvedSource(
            source_type="hf",
            repo_id=repo_id,
            repo_type=repo_type,
            requested_revision=req_rev,
            resolved_revision=commit_sha,
            files=files,
        )
