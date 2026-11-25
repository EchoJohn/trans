"""SQLite local state persistence for the lab client (supports resume across restarts)."""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from trans.common.db import open_sqlite
from trans.common.models import Manifest

CLIENT_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS local_jobs (
    job_id TEXT PRIMARY KEY,
    source_uri TEXT NOT NULL,
    output_dir TEXT NOT NULL,
    layout TEXT NOT NULL DEFAULT 'dir',
    manifest_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS local_chunks (
    job_id TEXT NOT NULL,
    file_idx INTEGER NOT NULL,
    chunk_idx INTEGER NOT NULL,
    status TEXT NOT NULL,
    sha256 TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (job_id, file_idx, chunk_idx),
    FOREIGN KEY (job_id) REFERENCES local_jobs(job_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS local_files (
    job_id TEXT NOT NULL,
    file_idx INTEGER NOT NULL,
    finalized INTEGER NOT NULL DEFAULT 0,
    sha256 TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (job_id, file_idx),
    FOREIGN KEY (job_id) REFERENCES local_jobs(job_id) ON DELETE CASCADE
);
"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class ClientStore:
    """Thread-safe local SQLite store tracking downloaded/written/acked chunks for resume."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = open_sqlite(db_path)
        with self._lock:
            self._conn.executescript(CLIENT_SCHEMA_SQL)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def register_job(
        self,
        manifest: Manifest,
        output_dir: Path,
        layout: str = "dir",
    ) -> None:
        now = _now_iso()
        with self._lock:
            existing = self._conn.execute(
                "SELECT job_id FROM local_jobs WHERE job_id = ?", (manifest.job_id,)
            ).fetchone()
            if existing:
                return
            self._conn.execute(
                """
                INSERT INTO local_jobs (job_id, source_uri, output_dir, layout, manifest_json, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    manifest.job_id,
                    manifest.source_uri,
                    str(output_dir.resolve()),
                    layout,
                    manifest.model_dump_json(),
                    "active",
                    now,
                    now,
                ),
            )
            for mf in manifest.files:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO local_files (job_id, file_idx, finalized, updated_at)
                    VALUES (?, ?, 0, ?)
                    """,
                    (manifest.job_id, mf.file_idx, now),
                )
            for ch in manifest.chunks:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO local_chunks (job_id, file_idx, chunk_idx, status, updated_at)
                    VALUES (?, ?, ?, 'pending', ?)
                    """,
                    (manifest.job_id, ch.file_idx, ch.chunk_idx, now),
                )
            self._conn.commit()

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM local_jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        return dict(row) if row else None

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM local_jobs ORDER BY created_at DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def set_job_status(self, job_id: str, status: str) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE local_jobs SET status = ?, updated_at = ? WHERE job_id = ?",
                (status, now, job_id),
            )
            self._conn.commit()

    def get_chunk_statuses(self, job_id: str) -> dict[tuple[int, int], str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT file_idx, chunk_idx, status FROM local_chunks WHERE job_id = ?",
                (job_id,),
            ).fetchall()
        return {(int(r["file_idx"]), int(r["chunk_idx"])): str(r["status"]) for r in rows}

    def set_chunk_status(
        self,
        job_id: str,
        file_idx: int,
        chunk_idx: int,
        status: str,
        sha256: str | None = None,
    ) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                """
                UPDATE local_chunks
                SET status = ?, sha256 = COALESCE(?, sha256), updated_at = ?
                WHERE job_id = ? AND file_idx = ? AND chunk_idx = ?
                """,
                (status, sha256, now, job_id, file_idx, chunk_idx),
            )
            self._conn.commit()

    def is_file_finalized(self, job_id: str, file_idx: int) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT finalized FROM local_files WHERE job_id = ? AND file_idx = ?",
                (job_id, file_idx),
            ).fetchone()
        return bool(row and row["finalized"])

    def mark_file_finalized(self, job_id: str, file_idx: int, sha256: str | None = None) -> None:
        now = _now_iso()
        with self._lock:
            self._conn.execute(
                """
                UPDATE local_files
                SET finalized = 1, sha256 = COALESCE(?, sha256), updated_at = ?
                WHERE job_id = ? AND file_idx = ?
                """,
                (sha256, now, job_id, file_idx),
            )
            self._conn.commit()

    def are_all_file_chunks_written(self, job_id: str, file_idx: int) -> bool:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM local_chunks
                WHERE job_id = ? AND file_idx = ? AND status = 'pending'
                """,
                (job_id, file_idx),
            ).fetchone()
        return row["cnt"] == 0
