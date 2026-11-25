"""File assembly, positional writes (pwrite), SHA-256 verification, and HF cache layout."""

from __future__ import annotations

import os
import shutil
import threading
from pathlib import Path

from trans.common.hashing import sha256_file
from trans.common.models import BundleEntry, Manifest, ManifestFile

COPY_BLOCK_SIZE = 1024 * 1024  # 1 MiB


class ChecksumMismatchError(Exception):
    """Raised when a chunk or assembled file fails SHA-256 verification."""


class DiskSpaceError(Exception):
    """Raised when the local destination does not have enough free disk space."""


def _hf_repo_cache_dirname(repo_type: str | None, repo_id: str) -> str:
    prefix = {"model": "models", "dataset": "datasets", "space": "spaces"}.get(
        repo_type or "model", "models"
    )
    safe_id = repo_id.replace("/", "--")
    return f"{prefix}--{safe_id}"


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError("pwrite returned 0")
        written += n


class FileAssembler:
    """Writes verified chunks at exact offsets, validates whole-file hashes, and supports HF cache layout."""

    def __init__(self, manifest: Manifest, output_dir: Path, layout: str = "dir") -> None:
        self.manifest = manifest
        self.output_dir = output_dir.resolve()
        self.layout = layout
        self._files_by_idx: dict[int, ManifestFile] = {f.file_idx: f for f in manifest.files}
        self._file_locks: dict[int, threading.Lock] = {
            f.file_idx: threading.Lock() for f in manifest.files
        }
        self._has_pwrite = hasattr(os, "pwrite")

        if self.layout == "hf-cache" and not manifest.repo_id:
            # Gracefully fall back to plain dir layout for non-repo sources
            self.layout = "dir"

    def _final_path_dir(self, mf: ManifestFile) -> Path:
        return self.output_dir / Path(*mf.rel_path.split("/"))

    def _hf_repo_root(self) -> Path:
        assert self.manifest.repo_id is not None
        return self.output_dir / _hf_repo_cache_dirname(
            self.manifest.repo_type, self.manifest.repo_id
        )

    def part_path(self, file_idx: int) -> Path:
        mf = self._files_by_idx[file_idx]
        if self.layout == "hf-cache":
            staging_dir = self._hf_repo_root() / ".trans_parts"
            return staging_dir / f"{file_idx}.part"
        final = self._final_path_dir(mf)
        return final.with_name(final.name + ".trans.part")

    def final_path(self, file_idx: int) -> Path:
        mf = self._files_by_idx[file_idx]
        if self.layout == "hf-cache":
            rev = self.manifest.resolved_revision or self.manifest.requested_revision or "main"
            return self._hf_repo_root() / "snapshots" / rev / Path(*mf.rel_path.split("/"))
        return self._final_path_dir(mf)

    def check_free_space(self, remaining_bytes: int) -> None:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        free = shutil.disk_usage(self.output_dir).free
        if free < remaining_bytes:
            raise DiskSpaceError(
                f"Insufficient free space in {self.output_dir}: need {remaining_bytes} bytes, have {free} bytes"
            )

    def prepare_file(self, file_idx: int) -> None:
        """Create parent directories and pre-size the .part file (sparse truncate)."""
        mf = self._files_by_idx[file_idx]
        pp = self.part_path(file_idx)
        pp.parent.mkdir(parents=True, exist_ok=True)
        with self._file_locks[file_idx]:
            if not pp.exists():
                with pp.open("wb") as f:
                    if mf.size > 0:
                        f.truncate(mf.size)
            else:
                cur_size = pp.stat().st_size
                if cur_size != mf.size:
                    with pp.open("r+b") as f:
                        f.truncate(mf.size)

    def write_slice_from_file(self, file_idx: int, offset: int, src_chunk_path: Path) -> None:
        """Write a verified slice chunk into target .part at exact byte offset and fsync."""
        pp = self.part_path(file_idx)
        if not pp.exists():
            self.prepare_file(file_idx)

        lock = self._file_locks[file_idx]
        if self._has_pwrite:
            fd = os.open(pp, os.O_RDWR)
            try:
                cur_off = offset
                with src_chunk_path.open("rb") as src:
                    while True:
                        buf = src.read(COPY_BLOCK_SIZE)
                        if not buf:
                            break
                        _pwrite_all(fd, buf, cur_off)
                        cur_off += len(buf)
                os.fsync(fd)
            finally:
                os.close(fd)
        else:
            with lock:
                with pp.open("r+b") as dst, src_chunk_path.open("rb") as src:
                    dst.seek(offset)
                    while True:
                        buf = src.read(COPY_BLOCK_SIZE)
                        if not buf:
                            break
                        dst.write(buf)
                    dst.flush()
                    os.fsync(dst.fileno())

    def write_bundle_from_file(
        self,
        entries: list[BundleEntry],
        src_chunk_path: Path,
    ) -> list[tuple[int, str | None]]:
        """Extract all files in a bundle chunk, fsync, verify, and finalize each one."""
        finalized: list[tuple[int, str | None]] = []
        with src_chunk_path.open("rb") as src:
            for entry in entries:
                pp = self.part_path(entry.file_idx)
                pp.parent.mkdir(parents=True, exist_ok=True)
                src.seek(entry.offset_in_bundle)
                remaining = entry.length
                with self._file_locks[entry.file_idx]:
                    with pp.open("wb") as dst:
                        while remaining > 0:
                            buf = src.read(min(remaining, COPY_BLOCK_SIZE))
                            if not buf:
                                raise OSError(
                                    f"Unexpected EOF extracting bundle entry for file_idx={entry.file_idx}"
                                )
                            dst.write(buf)
                            remaining -= len(buf)
                        dst.flush()
                        os.fsync(dst.fileno())
                digest = self.finalize_file(entry.file_idx)
                finalized.append((entry.file_idx, digest))
        return finalized

    def finalize_file(self, file_idx: int) -> str | None:
        """Verify whole-file SHA-256 (if expected or hf-cache) and atomically place final file."""
        mf = self._files_by_idx[file_idx]
        pp = self.part_path(file_idx)
        if not pp.exists():
            # Already finalized previously
            fp = self.final_path(file_idx)
            if fp.exists():
                return mf.sha256
            raise FileNotFoundError(f"Missing part file for file_idx={file_idx}: {pp}")

        if pp.stat().st_size != mf.size:
            raise ChecksumMismatchError(
                f"Size mismatch for {mf.rel_path}: expected {mf.size}, got {pp.stat().st_size}"
            )

        actual_sha: str | None = None
        if mf.sha256 or self.layout == "hf-cache":
            actual_sha = sha256_file(pp)
            if mf.sha256 and actual_sha.lower() != mf.sha256.lower():
                raise ChecksumMismatchError(
                    f"Whole-file SHA-256 mismatch for {mf.rel_path}: "
                    f"expected {mf.sha256}, got {actual_sha}"
                )

        if self.layout == "hf-cache":
            self._place_hf_cache_file(mf, pp, actual_sha)
        else:
            fp = self._final_path_dir(mf)
            fp.parent.mkdir(parents=True, exist_ok=True)
            os.replace(pp, fp)

        return actual_sha

    def _place_hf_cache_file(self, mf: ManifestFile, part_path: Path, actual_sha: str | None) -> None:
        repo_root = self._hf_repo_root()
        blobs_dir = repo_root / "blobs"
        refs_dir = repo_root / "refs"
        rev = self.manifest.resolved_revision or self.manifest.requested_revision or "main"
        snap_path = repo_root / "snapshots" / rev / Path(*mf.rel_path.split("/"))

        blobs_dir.mkdir(parents=True, exist_ok=True)
        refs_dir.mkdir(parents=True, exist_ok=True)
        snap_path.parent.mkdir(parents=True, exist_ok=True)

        blob_name = mf.sha256 or actual_sha or (mf.etag or "").strip('"')
        blob_path = blobs_dir / blob_name
        os.replace(part_path, blob_path)

        # Write refs/<requested_revision>
        ref_name = self.manifest.requested_revision or "main"
        ref_file = refs_dir / ref_name
        ref_file.parent.mkdir(parents=True, exist_ok=True)
        ref_file.write_text(rev, encoding="utf-8")

        # Create relative symlink snapshots/<rev>/<rel_path> -> ../../blobs/<blob_name>
        if snap_path.exists() or snap_path.is_symlink():
            snap_path.unlink()
        rel_target = os.path.relpath(blob_path, snap_path.parent)
        try:
            os.symlink(rel_target, snap_path)
        except OSError:
            # Windows without Developer Mode / symlink privilege: fall back to hardlink or copy
            try:
                os.link(blob_path, snap_path)
            except OSError:
                shutil.copy2(blob_path, snap_path)

    def cleanup_hf_temp(self) -> None:
        if self.layout == "hf-cache":
            shutil.rmtree(self._hf_repo_root() / ".trans_parts", ignore_errors=True)
