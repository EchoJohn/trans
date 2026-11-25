"""SQLite persistence and manifest/chunk planning for trans-agent."""

from __future__ import annotations

import json
import math
import shutil
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from trans.agent.resolvers.base import ResolvedFile, ResolvedSource
from trans.common.db import open_sqlite
from trans.common.models import (
    BundleEntry,
    ChunkKind,
    ChunkStatus,
    JobStatus,
    JobSummary,
    Manifest,
    ManifestChunk,
    ManifestFile,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    source_uri TEXT NOT NULL,
    source_type TEXT,
    status TEXT NOT NULL,
    error TEXT,
    manifest_json TEXT,
    chunk_size INTEGER NOT NULL,
    total_files INTEGER NOT NULL DEFAULT 0,
    total_chunks INTEGER NOT NULL DEFAULT 0,
    total_size INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_activity_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS job_files (
    job_id TEXT NOT NULL,
    file_idx INTEGER NOT NULL,
    rel_path TEXT NOT NULL,
    size INTEGER NOT NULL,
    backend TEXT NOT NULL,
    url TEXT,
    headers_json TEXT NOT NULL,
    sha256 TEXT,
    etag TEXT,
    supports_range INTEGER NOT NULL,
    rclone_spec TEXT,
    rclone_extra_args_json TEXT NOT NULL,
    PRIMARY KEY (job_id, file_idx),
    FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS chunks (
    job_id TEXT NOT NULL,
    file_idx INTEGER NOT NULL,
    chunk_idx INTEGER NOT NULL,
    kind TEXT NOT NULL,
    offset INTEGER NOT NULL,
    length INTEGER NOT NULL,
    entries_json TEXT NOT NULL,
    status TEXT NOT NULL,
    sha256 TEXT,
    retries INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (job_id, file_idx, chunk_idx),
    FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_chunks_job_status ON chunks(job_id, status);
"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso(val: str) -> datetime:
    return datetime.fromisoformat(val)


def build_manifest(
    job_id: str,
    source_uri: str,
    resolved: ResolvedSource,
    chunk_size: int,
    bundle_threshold: int | None = None,
) -> Manifest:
    """Create a Manifest with file list, slice chunks, and bundled small-file chunks."""
    if bundle_threshold is None:
        bundle_threshold = min(chunk_size // 4, 4 * 1024 * 1024)

    manifest_files: list[ManifestFile] = []
    for idx, rf in enumerate(resolved.files):
        manifest_files.append(
            ManifestFile(
                file_idx=idx,
                rel_path=rf.rel_path,
                size=rf.size,
                sha256=rf.sha256,
                etag=rf.etag,
                supports_range=rf.supports_range,
            )
        )

    small_indices = [
        mf.file_idx for mf in manifest_files if mf.size < bundle_threshold and bundle_threshold > 0
    ]
    # Only bundle if there are at least 2 small files
    bundled_set = set(small_indices) if len(small_indices) >= 2 else set()

    chunks: list[ManifestChunk] = []

    # 1. Pack bundled small files into bundle chunks (file_idx = -1)
    if bundled_set:
        bundle_idx = 0
        current_entries: list[BundleEntry] = []
        current_offset = 0
        for f_idx in small_indices:
            mf = manifest_files[f_idx]
            if current_entries and current_offset + mf.size > chunk_size:
                chunks.append(
                    ManifestChunk(
                        file_idx=-1,
                        chunk_idx=bundle_idx,
                        kind=ChunkKind.BUNDLE,
                        offset=0,
                        length=current_offset,
                        entries=current_entries,
                    )
                )
                bundle_idx += 1
                current_entries = []
                current_offset = 0
            current_entries.append(
                BundleEntry(file_idx=f_idx, offset_in_bundle=current_offset, length=mf.size)
            )
            current_offset += mf.size
        if current_entries:
            chunks.append(
                ManifestChunk(
                    file_idx=-1,
                    chunk_idx=bundle_idx,
                    kind=ChunkKind.BUNDLE,
                    offset=0,
                    length=current_offset,
                    entries=current_entries,
                )
            )

    # 2. Slice remaining files
    for mf in manifest_files:
        if mf.file_idx in bundled_set:
            continue
        if mf.size == 0:
            chunks.append(
                ManifestChunk(
                    file_idx=mf.file_idx,
                    chunk_idx=0,
                    kind=ChunkKind.SLICE,
                    offset=0,
                    length=0,
                )
            )
            continue
        num_chunks = math.ceil(mf.size / chunk_size)
        for c_idx in range(num_chunks):
            off = c_idx * chunk_size
            length = min(chunk_size, mf.size - off)
            chunks.append(
                ManifestChunk(
                    file_idx=mf.file_idx,
                    chunk_idx=c_idx,
                    kind=ChunkKind.SLICE,
                    offset=off,
                    length=length,
                )
            )

    total_size = sum(mf.size for mf in manifest_files)
    return Manifest(
        job_id=job_id,
        source_uri=source_uri,
        source_type=resolved.source_type,
        repo_id=resolved.repo_id,
        repo_type=resolved.repo_type,
        requested_revision=resolved.requested_revision,
        resolved_revision=resolved.resolved_revision,
        chunk_size=chunk_size,
        total_size=total_size,
        files=manifest_files,
        chunks=chunks,
    )


class AgentStore:
    """Thread-safe SQLite store for trans-agent jobs, files, and chunk states."""

    def __init__(self, db_path: Path, buffer_dir: Path) -> None:
        self.db_path = db_path
        self.buffer_dir = buffer_dir
        self.buffer_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = open_sqlite(db_path)
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def chunk_path(self, job_id: str, file_idx: int, chunk_idx: int) -> Path:
        return self.buffer_dir / job_id / f"{file_idx}_{chunk_idx}.bin"

    def chunk_part_path(self, job_id: str, file_idx: int, chunk_idx: int) -> Path:
        return self.buffer_dir / job_id / f"{file_idx}_{chunk_idx}.part"

    def job_buffer_dir(self, job_id: str) -> Path:
        return self.buffer_dir / job_id

    def recover_on_startup(self) -> None:
        """Reconcile SQLite state with buffer files after an unexpected restart."""
        now = _now_iso()
        with self._lock:
            # 1. Jobs stuck in RESOLVING cannot resume mid-resolve
            self._conn.execute(
                "UPDATE jobs SET status = ?, error = ?, updated_at = ? WHERE status = ?",
                (JobStatus.FAILED.value, "Agent restarted while resolving source", now, JobStatus.RESOLVING.value),
            )
            # 2. Reset any FETCHING chunks back to PENDING
            self._conn.execute(
                "UPDATE chunks SET status = ?, updated_at = ? WHERE status = ?",
                (ChunkStatus.PENDING.value, now, ChunkStatus.FETCHING.value),
            )
            # 3. Verify READY chunks exist with expected length on disk
            rows = self._conn.execute(
                "SELECT job_id, file_idx, chunk_idx, length FROM chunks WHERE status = ?",
                (ChunkStatus.READY.value,),
            ).fetchall()
            for r in rows:
                p = self.chunk_path(r["job_id"], r["file_idx"], r["chunk_idx"])
                if not p.exists() or p.stat().st_size != r["length"]:
                    try:
                        p.unlink(missing_ok=True)
                    except OSError:
                        pass
                    self._conn.execute(
                        "UPDATE chunks SET status = ?, sha256 = NULL, updated_at = ? "
                        "WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?",
                        (ChunkStatus.PENDING.value, now, r["job_id"], r["file_idx"], r["chunk_idx"]),
                    )
            self._conn.commit()

        # 4. Delete leftover .part files
        if self.buffer_dir.exists():
            for part_file in self.buffer_dir.rglob("*.part"):
                try:
                    part_file.unlink(missing_ok=True)
                except OSError:
                    pass

    def create_job(self, job_id: str, source_uri: str, chunk_size: int) -> JobSummary:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO jobs (job_id, source_uri, status, chunk_size, created_at, updated_at, last_activity_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (job_id, source_uri, JobStatus.RESOLVING.value, chunk_size, now, now, now),
            )
            self._conn.commit()
        summary = self.get_job_summary(job_id)
        assert summary is not None
        return summary

    def populate_resolved_job(
        self,
        job_id: str,
        resolved: ResolvedSource,
        manifest: Manifest,
    ) -> None:
        now = _now_iso()
        with self._lock:
            row = self._conn.execute("SELECT status FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if not row or row["status"] == JobStatus.CANCELLED.value:
                return
            self._conn.execute(
                """
                UPDATE jobs
                SET source_type = ?, status = ?, manifest_json = ?,
                    total_files = ?, total_chunks = ?, total_size = ?,
                    updated_at = ?, last_activity_at = ?
                WHERE job_id = ?
                """,
                (
                    resolved.source_type,
                    JobStatus.ACTIVE.value,
                    manifest.model_dump_json(),
                    len(manifest.files),
                    len(manifest.chunks),
                    manifest.total_size,
                    now,
                    now,
                    job_id,
                ),
            )
            for idx, rf in enumerate(resolved.files):
                self._conn.execute(
                    """
                    INSERT INTO job_files (
                        job_id, file_idx, rel_path, size, backend, url, headers_json,
                        sha256, etag, supports_range, rclone_spec, rclone_extra_args_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        idx,
                        rf.rel_path,
                        rf.size,
                        rf.backend,
                        rf.url,
                        json.dumps(rf.headers),
                        rf.sha256,
                        rf.etag,
                        1 if rf.supports_range else 0,
                        rf.rclone_spec,
                        json.dumps(rf.rclone_extra_args),
                    ),
                )
            for ch in manifest.chunks:
                entries_json = json.dumps([e.model_dump() for e in ch.entries])
                self._conn.execute(
                    """
                    INSERT INTO chunks (
                        job_id, file_idx, chunk_idx, kind, offset, length,
                        entries_json, status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        ch.file_idx,
                        ch.chunk_idx,
                        ch.kind.value,
                        ch.offset,
                        ch.length,
                        entries_json,
                        ChunkStatus.PENDING.value,
                        now,
                    ),
                )
            self._conn.commit()

    def set_job_status(self, job_id: str, status: JobStatus, error: str | None = None) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET status = ?, error = COALESCE(?, error), updated_at = ? WHERE job_id = ?",
                (status.value, error, now, job_id),
            )
            self._conn.commit()

    def touch_job_activity(self, job_id: str) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET last_activity_at = ?, updated_at = ? WHERE job_id = ?",
                (now, now, job_id),
            )
            # Revive STALLED job if client comes back
            self._conn.execute(
                "UPDATE jobs SET status = ? WHERE job_id = ? AND status = ?",
                (JobStatus.ACTIVE.value, job_id, JobStatus.STALLED.value),
            )
            self._conn.commit()

    def get_job_row(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            return dict(row) if row else None

    def get_manifest(self, job_id: str) -> Manifest | None:
        row = self.get_job_row(job_id)
        if not row or not row["manifest_json"]:
            return None
        return Manifest.model_validate_json(row["manifest_json"])

    def get_job_summary(self, job_id: str) -> JobSummary | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
            if not row:
                return None
            stats = self._conn.execute(
                """
                SELECT status, COUNT(*) AS cnt, COALESCE(SUM(length), 0) AS total_len
                FROM chunks WHERE job_id = ? GROUP BY status
                """,
                (job_id,),
            ).fetchall()
        counts = {s["status"]: (s["cnt"], s["total_len"]) for s in stats}
        return JobSummary(
            job_id=row["job_id"],
            source_uri=row["source_uri"],
            source_type=row["source_type"],
            status=JobStatus(row["status"]),
            error=row["error"],
            total_files=row["total_files"],
            total_chunks=row["total_chunks"],
            total_size=row["total_size"],
            chunks_pending=counts.get(ChunkStatus.PENDING.value, (0, 0))[0],
            chunks_fetching=counts.get(ChunkStatus.FETCHING.value, (0, 0))[0],
            chunks_ready=counts.get(ChunkStatus.READY.value, (0, 0))[0],
            chunks_acked=counts.get(ChunkStatus.ACKED.value, (0, 0))[0],
            bytes_ready=counts.get(ChunkStatus.READY.value, (0, 0))[1],
            bytes_acked=counts.get(ChunkStatus.ACKED.value, (0, 0))[1],
            created_at=_parse_iso(row["created_at"]),
            updated_at=_parse_iso(row["updated_at"]),
        )

    def list_jobs(self) -> list[JobSummary]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id FROM jobs ORDER BY created_at DESC"
            ).fetchall()
        out: list[JobSummary] = []
        for r in rows:
            s = self.get_job_summary(r["job_id"])
            if s:
                out.append(s)
        return out

    def get_file_meta(self, job_id: str, file_idx: int) -> ResolvedFile | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM job_files WHERE job_id = ? AND file_idx = ?",
                (job_id, file_idx),
            ).fetchone()
        if not row:
            return None
        return ResolvedFile(
            rel_path=row["rel_path"],
            size=row["size"],
            backend=row["backend"],
            url=row["url"],
            headers=json.loads(row["headers_json"]),
            sha256=row["sha256"],
            etag=row["etag"],
            supports_range=bool(row["supports_range"]),
            rclone_spec=row["rclone_spec"],
            rclone_extra_args=json.loads(row["rclone_extra_args_json"]),
        )

    def get_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM chunks WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?",
                (job_id, file_idx, chunk_idx),
            ).fetchone()
        return dict(row) if row else None

    def get_file_chunks(self, job_id: str, file_idx: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM chunks WHERE job_id = ? AND file_idx = ? ORDER BY chunk_idx ASC",
                (job_id, file_idx),
            ).fetchall()
        return [dict(r) for r in rows]

    def list_pending_chunks_for_active_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT c.*, COALESCE(jf.supports_range, 1) AS file_supports_range
                FROM chunks c
                JOIN jobs j ON j.job_id = c.job_id
                LEFT JOIN job_files jf ON jf.job_id = c.job_id AND jf.file_idx = c.file_idx
                WHERE j.status = ? AND c.status = ?
                ORDER BY j.created_at ASC, c.file_idx ASC, c.chunk_idx ASC
                """,
                (JobStatus.ACTIVE.value, ChunkStatus.PENDING.value),
            ).fetchall()
        return [dict(r) for r in rows]

    def set_chunk_status(
        self,
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        status: ChunkStatus,
        *,
        sha256: str | None = None,
        last_error: str | None = None,
        increment_retries: bool = False,
        expected_status: ChunkStatus | None = None,
    ) -> bool:
        now = _now_iso()
        with self._lock:
            sql = "UPDATE chunks SET status = ?, updated_at = ?"
            params: list[Any] = [status.value, now]
            if sha256 is not None:
                sql += ", sha256 = ?"
                params.append(sha256)
            elif status == ChunkStatus.PENDING:
                sql += ", sha256 = NULL"
            if last_error is not None:
                sql += ", last_error = ?"
                params.append(last_error)
            if increment_retries:
                sql += ", retries = retries + 1"
            sql += " WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?"
            params.extend([job_id, file_idx, chunk_idx])
            if expected_status is not None:
                sql += " AND status = ?"
                params.append(expected_status.value)
            cur = self._conn.execute(sql, params)
            self._conn.commit()
            return cur.rowcount > 0

    def ack_chunk(self, job_id: str, file_idx: int, chunk_idx: int) -> tuple[bool, bool]:
        """Mark chunk ACKED, remove its file, and return (chunk_existed, job_completed)."""
        now = _now_iso()
        job_completed = False
        with self._lock:
            row = self._conn.execute(
                "SELECT status FROM chunks WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?",
                (job_id, file_idx, chunk_idx),
            ).fetchone()
            if not row:
                return False, False
            self._conn.execute(
                "UPDATE chunks SET status = ?, updated_at = ? WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?",
                (ChunkStatus.ACKED.value, now, job_id, file_idx, chunk_idx),
            )
            self._conn.execute(
                "UPDATE jobs SET last_activity_at = ?, updated_at = ? WHERE job_id = ?",
                (now, now, job_id),
            )
            remaining = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM chunks WHERE job_id = ? AND status != ?",
                (job_id, ChunkStatus.ACKED.value),
            ).fetchone()["cnt"]
            if remaining == 0:
                self._conn.execute(
                    "UPDATE jobs SET status = ?, updated_at = ? WHERE job_id = ? AND status = ?",
                    (JobStatus.COMPLETED.value, now, job_id, JobStatus.ACTIVE.value),
                )
                job_completed = True
            self._conn.commit()

        # Remove chunk file from disk
        p = self.chunk_path(job_id, file_idx, chunk_idx)
        try:
            p.unlink(missing_ok=True)
        except OSError:
            pass
        if job_completed:
            shutil.rmtree(self.job_buffer_dir(job_id), ignore_errors=True)
        return True, job_completed

    def nack_chunk(self, job_id: str, file_idx: int, chunk_idx: int, reason: str) -> bool:
        """Reset a READY chunk back to PENDING and delete its buffered file so it gets re-fetched."""
        now = _now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE chunks
                SET status = ?, sha256 = NULL, last_error = ?, updated_at = ?
                WHERE job_id = ? AND file_idx = ? AND chunk_idx = ? AND status != ?
                """,
                (
                    ChunkStatus.PENDING.value,
                    f"NACK: {reason}",
                    now,
                    job_id,
                    file_idx,
                    chunk_idx,
                    ChunkStatus.ACKED.value,
                ),
            )
            self._conn.commit()
            changed = cur.rowcount > 0
        if changed:
            self.chunk_path(job_id, file_idx, chunk_idx).unlink(missing_ok=True)
            self.chunk_part_path(job_id, file_idx, chunk_idx).unlink(missing_ok=True)
        return changed

    def get_budget_stats(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT status, COUNT(*) AS cnt, COALESCE(SUM(length), 0) AS total_len
                FROM chunks WHERE status IN (?, ?) GROUP BY status
                """,
                (ChunkStatus.FETCHING.value, ChunkStatus.READY.value),
            ).fetchall()
            active_jobs = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM jobs WHERE status IN (?, ?)",
                (JobStatus.RESOLVING.value, JobStatus.ACTIVE.value),
            ).fetchone()["cnt"]
        by_status = {r["status"]: (r["cnt"], r["total_len"]) for r in rows}
        fetching_cnt, fetching_bytes = by_status.get(ChunkStatus.FETCHING.value, (0, 0))
        ready_cnt, ready_bytes = by_status.get(ChunkStatus.READY.value, (0, 0))
        return {
            "fetching_chunks": fetching_cnt,
            "ready_chunks": ready_cnt,
            "buffer_used_bytes": ready_bytes,
            "buffer_reserved_bytes": ready_bytes + fetching_bytes,
            "active_jobs": active_jobs,
        }

    def find_stalled_jobs(self, cutoff_iso: str) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id FROM jobs WHERE status = ? AND last_activity_at < ?",
                (JobStatus.ACTIVE.value, cutoff_iso),
            ).fetchall()
        return [r["job_id"] for r in rows]

    def stall_job(self, job_id: str) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET status = ?, updated_at = ? WHERE job_id = ? AND status = ?",
                (JobStatus.STALLED.value, now, job_id, JobStatus.ACTIVE.value),
            )
            self._conn.execute(
                "UPDATE chunks SET status = ?, sha256 = NULL, updated_at = ? WHERE job_id = ? AND status IN (?, ?)",
                (
                    ChunkStatus.PENDING.value,
                    now,
                    job_id,
                    ChunkStatus.READY.value,
                    ChunkStatus.FETCHING.value,
                ),
            )
            self._conn.commit()
        shutil.rmtree(self.job_buffer_dir(job_id), ignore_errors=True)

    def get_active_job_ids(self) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id FROM jobs WHERE status IN (?, ?)",
                (JobStatus.RESOLVING.value, JobStatus.ACTIVE.value),
            ).fetchall()
        return {r["job_id"] for r in rows}
