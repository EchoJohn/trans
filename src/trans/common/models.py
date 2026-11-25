"""Shared protocol models between trans-agent (VPS) and trans (client)."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Literal

from pydantic import BaseModel, Field


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class JobStatus(str, Enum):
    RESOLVING = "resolving"
    ACTIVE = "active"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    STALLED = "stalled"


class ChunkStatus(str, Enum):
    PENDING = "pending"
    FETCHING = "fetching"
    READY = "ready"
    ACKED = "acked"


class ChunkKind(str, Enum):
    SLICE = "slice"
    BUNDLE = "bundle"


class CreateJobRequest(BaseModel):
    source: str = Field(..., description="Source URI, e.g. hf://org/repo, https://..., gdrive://...")
    revision: str | None = Field(default=None, description="Optional branch/tag/commit for HF or GitHub")
    include: list[str] = Field(default_factory=list, description="Glob patterns to include")
    exclude: list[str] = Field(default_factory=list, description="Glob patterns to exclude")
    chunk_size: int = Field(default=256 * 1024 * 1024, ge=4096, description="Chunk size in bytes")
    bundle_threshold: int | None = Field(
        default=None,
        description="Files strictly smaller than this are bundled together; defaults to min(chunk_size // 4, 4 MiB)",
    )


class ManifestFile(BaseModel):
    file_idx: int
    rel_path: str
    size: int
    sha256: str | None = None
    etag: str | None = None
    supports_range: bool = True


class BundleEntry(BaseModel):
    file_idx: int
    offset_in_bundle: int
    length: int


class ManifestChunk(BaseModel):
    file_idx: int  # >= 0 for slice chunks; -1 for bundle chunks
    chunk_idx: int
    kind: ChunkKind = ChunkKind.SLICE
    offset: int = 0
    length: int
    entries: list[BundleEntry] = Field(default_factory=list)


class Manifest(BaseModel):
    job_id: str
    source_uri: str
    source_type: str
    repo_id: str | None = None
    repo_type: Literal["model", "dataset", "space"] | None = None
    requested_revision: str | None = None
    resolved_revision: str | None = None
    chunk_size: int
    total_size: int
    files: list[ManifestFile]
    chunks: list[ManifestChunk]
    created_at: datetime = Field(default_factory=utc_now)


class JobSummary(BaseModel):
    job_id: str
    source_uri: str
    source_type: str | None = None
    status: JobStatus
    error: str | None = None
    total_files: int = 0
    total_chunks: int = 0
    total_size: int = 0
    chunks_pending: int = 0
    chunks_fetching: int = 0
    chunks_ready: int = 0
    chunks_acked: int = 0
    bytes_ready: int = 0
    bytes_acked: int = 0
    created_at: datetime
    updated_at: datetime


class ChunkAckRequest(BaseModel):
    sha256: str | None = None


class ChunkNackRequest(BaseModel):
    reason: str = "checksum mismatch"


class HealthResponse(BaseModel):
    status: str = "ok"
    version: str
    buffer_dir: str
    buffer_max_bytes: int
    buffer_used_bytes: int
    buffer_reserved_bytes: int
    disk_free_bytes: int
    min_free_bytes: int
    active_jobs: int
    ready_chunks: int
    fetching_chunks: int
