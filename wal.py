from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Any

_VALID_OPS = {"set", "delete", "clear"}


@dataclass
class ReplayResult:
    entries: list[dict[str, Any]]
    skipped_corrupt: int


def _is_valid_entry(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False

    op = entry.get("op")
    if op not in _VALID_OPS:
        return False

    if op == "clear":
        return True

    key = entry.get("key")
    if not isinstance(key, str) or not key.strip():
        return False

    if op == "delete":
        return True

    # "set" entries require a value and an optional finite expiration timestamp.
    if "value" not in entry:
        return False

    expires_at = entry.get("expires_at")
    if expires_at is not None and (
        isinstance(expires_at, bool)
        or not isinstance(expires_at, (int, float))
        or not math.isfinite(expires_at)
    ):
        return False

    return True


class WriteAheadLog:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).resolve()

    def size_bytes(self) -> int:
        return self.path.stat().st_size if self.path.exists() else 0

    def append(self, entry: dict[str, Any]) -> None:
        """Serialize, append, and fsync one operation to the WAL."""
        if not _is_valid_entry(entry):
            raise ValueError(f"Invalid WAL entry: {entry!r}")

        # Serialize before opening so non-JSON values never leave partial bytes on disk.
        line = json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n"
        self.path.parent.mkdir(parents=True, exist_ok=True)

        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def replay(self) -> ReplayResult:
        """Read all valid entries from disk, counting and skipping corrupt records."""
        if not self.path.exists():
            return ReplayResult(entries=[], skipped_corrupt=0)

        entries: list[dict[str, Any]] = []
        skipped_corrupt = 0

        with self.path.open("r", encoding="utf-8", errors="replace") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue

                try:
                    parsed = json.loads(line)
                except json.JSONDecodeError:
                    skipped_corrupt += 1
                    continue

                if not _is_valid_entry(parsed):
                    skipped_corrupt += 1
                    continue

                entries.append(parsed)

        return ReplayResult(entries=entries, skipped_corrupt=skipped_corrupt)

    def rewrite(self, entries: list[dict[str, Any]]) -> None:
        """Atomically replace the WAL with a compacted snapshot of live entries."""
        serialized: list[str] = []
        for entry in entries:
            if not _is_valid_entry(entry):
                raise ValueError(f"Invalid WAL entry during compaction: {entry!r}")
            serialized.append(
                json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n"
            )

        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None

        try:
            # Create temp file in the same directory so os.replace stays atomic on Windows.
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.path.parent,
                prefix=f".{self.path.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_handle:
                tmp_path = Path(tmp_handle.name)
                tmp_handle.writelines(serialized)
                tmp_handle.flush()
                os.fsync(tmp_handle.fileno())

            # File handle is closed before os.replace to avoid Windows file-lock errors.
            os.replace(tmp_path, self.path)
            tmp_path = None
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)