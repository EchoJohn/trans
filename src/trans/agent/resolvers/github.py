"""GitHub Releases and Repository source file resolver."""

from __future__ import annotations

from urllib.parse import quote

import httpx

from trans.agent.resolvers.base import BaseResolver, ResolvedFile, ResolvedSource, ResolverError
from trans.common.config import AgentConfig

GITHUB_API = "https://api.github.com"
GITHUB_RAW = "https://raw.githubusercontent.com"


def _parse_gh_uri(uri: str) -> tuple[str, str, str, str | None]:
    """Return (mode: 'release'|'repo', owner, repo, ref_or_tag)."""
    lower = uri.lower()
    if lower.startswith("gh-release://"):
        mode = "release"
        rest = uri[len("gh-release://") :]
    elif lower.startswith("gh://"):
        mode = "repo"
        rest = uri[len("gh://") :]
    else:
        raise ResolverError(f"Unsupported GitHub URI: {uri}")

    rest = rest.strip("/")
    ref: str | None = None
    if "@" in rest:
        rest, ref = rest.rsplit("@", 1)
    parts = rest.split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ResolverError(f"Invalid GitHub repo format (expected owner/repo): {uri}")
    return mode, parts[0], parts[1], ref


class GitHubResolver(BaseResolver):
    name = "github"

    def __init__(self, api_base: str = GITHUB_API, raw_base: str = GITHUB_RAW) -> None:
        self.api_base = api_base.rstrip("/")
        self.raw_base = raw_base.rstrip("/")

    def can_handle(self, uri: str) -> bool:
        lower = uri.lower()
        return lower.startswith("gh-release://") or lower.startswith("gh://")

    async def resolve(
        self,
        uri: str,
        *,
        revision: str | None,
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        mode, owner, repo, uri_ref = _parse_gh_uri(uri)
        req_ref = revision or uri_ref

        headers: dict[str, str] = {"Accept": "application/vnd.github+json"}
        if config.github_token:
            headers["Authorization"] = f"Bearer {config.github_token}"

        if mode == "release":
            return await self._resolve_release(owner, repo, req_ref, headers, config, http_client)
        return await self._resolve_repo(owner, repo, req_ref, headers, http_client)

    async def _resolve_release(
        self,
        owner: str,
        repo: str,
        tag: str | None,
        headers: dict[str, str],
        config: AgentConfig,
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        if tag:
            url = f"{self.api_base}/repos/{owner}/{repo}/releases/tags/{quote(tag, safe='')}"
        else:
            url = f"{self.api_base}/repos/{owner}/{repo}/releases/latest"

        try:
            resp = await http_client.get(url, headers=headers, follow_redirects=True)
        except httpx.HTTPError as exc:
            raise ResolverError(f"GitHub API request failed: {exc}") from exc

        if resp.status_code >= 400:
            raise ResolverError(
                f"GitHub release lookup failed ({resp.status_code}) for {owner}/{repo}@{tag or 'latest'}"
            )
        data = resp.json()
        tag_name = data.get("tag_name") or tag
        files: list[ResolvedFile] = []
        for asset in data.get("assets", []):
            if config.github_token:
                dl_url = asset["url"]
                dl_headers = {
                    "Authorization": f"Bearer {config.github_token}",
                    "Accept": "application/octet-stream",
                }
            else:
                dl_url = asset["browser_download_url"]
                dl_headers = {}
            files.append(
                ResolvedFile(
                    rel_path=asset["name"],
                    size=int(asset["size"]),
                    backend="http",
                    url=dl_url,
                    headers=dl_headers,
                    supports_range=True,
                )
            )
        return ResolvedSource(
            source_type="github",
            repo_id=f"{owner}/{repo}",
            requested_revision=tag,
            resolved_revision=tag_name,
            files=files,
        )

    async def _resolve_repo(
        self,
        owner: str,
        repo: str,
        ref: str | None,
        headers: dict[str, str],
        http_client: httpx.AsyncClient,
    ) -> ResolvedSource:
        if not ref:
            repo_resp = await http_client.get(
                f"{self.api_base}/repos/{owner}/{repo}", headers=headers, follow_redirects=True
            )
            if repo_resp.status_code >= 400:
                raise ResolverError(f"GitHub repo lookup failed ({repo_resp.status_code})")
            ref = repo_resp.json().get("default_branch", "main")

        commit_resp = await http_client.get(
            f"{self.api_base}/repos/{owner}/{repo}/commits/{quote(ref, safe='')}",
            headers=headers,
            follow_redirects=True,
        )
        if commit_resp.status_code >= 400:
            raise ResolverError(f"GitHub commit lookup failed ({commit_resp.status_code}) for {ref}")
        commit_sha = commit_resp.json()["sha"]

        tree_resp = await http_client.get(
            f"{self.api_base}/repos/{owner}/{repo}/git/trees/{commit_sha}?recursive=1",
            headers=headers,
            follow_redirects=True,
        )
        if tree_resp.status_code >= 400:
            raise ResolverError(f"GitHub tree lookup failed ({tree_resp.status_code})")

        tree_data = tree_resp.json()
        raw_headers: dict[str, str] = {}
        if "Authorization" in headers:
            raw_headers["Authorization"] = headers["Authorization"]

        files: list[ResolvedFile] = []
        for entry in tree_data.get("tree", []):
            if entry.get("type") != "blob":
                continue
            rel_path = entry["path"]
            size = int(entry.get("size", 0))
            dl_url = f"{self.raw_base}/{owner}/{repo}/{commit_sha}/{quote(rel_path, safe='/')}"
            files.append(
                ResolvedFile(
                    rel_path=rel_path,
                    size=size,
                    backend="http",
                    url=dl_url,
                    headers=dict(raw_headers),
                    etag=entry.get("sha"),
                    supports_range=True,
                )
            )

        return ResolvedSource(
            source_type="github",
            repo_id=f"{owner}/{repo}",
            requested_revision=ref,
            resolved_revision=commit_sha,
            files=files,
        )
