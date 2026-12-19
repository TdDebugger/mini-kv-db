from collections.abc import Callable
import copy
import math
from pathlib import Path
import tempfile
import threading
import time
from typing import Any

from wal import WriteAheadLog

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_WAL_PATH = BASE_DIR / "kv.wal"


def _validate_key(key: str) -> None:
    if not isinstance(key, str) or not key.strip():
        raise ValueError("Key must be a non-empty string.")


def _validate_ttl(ttl: float | None) -> None:
    if ttl is None:
        return
    if (
        isinstance(ttl, bool)
        or not isinstance(ttl, (int, float))
        or not math.isfinite(ttl)
        or ttl <= 0
    ):
        raise ValueError("TTL must be a positive finite number of seconds.")


class KVStore:
    def __init__(
        self,
        wal_path: str | Path = DEFAULT_WAL_PATH,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.wal = WriteAheadLog(wal_path)
        self._clock = clock
        self._lock = threading.RLock()
        self._data: dict[str, tuple[Any, float | None]] = {}
        self._wal_entries = 0
        self._skipped_corrupt = 0
        self._compactions = 0
        self._replay()

    @staticmethod
    def _is_expired(expires_at: float | None, now: float) -> bool:
        return expires_at is not None and now >= expires_at

    def _purge_expired_key(self, key: str, now: float) -> None:
        item = self._data.get(key)
        if item is not None and self._is_expired(item[1], now):
            del self._data[key]

    def _purge_expired(self, now: float) -> None:
        expired_keys = [
            key
            for key, (_val, expires_at) in self._data.items()
            if self._is_expired(expires_at, now)
        ]
        for key in expired_keys:
            del self._data[key]

    def _replay(self) -> None:
        now = self._clock()
        result = self.wal.replay()
        self._skipped_corrupt = result.skipped_corrupt
        self._wal_entries = len(result.entries)

        for entry in result.entries:
            op = entry["op"]
            if op == "set":
                key = entry["key"]
                expires_at = entry.get("expires_at")
                if self._is_expired(expires_at, now):
                    # Drop any earlier non-expiring copy if the newer TTL version expired.
                    self._data.pop(key, None)
                else:
                    self._data[key] = (copy.deepcopy(
                        entry["value"]), expires_at)
            elif op == "delete":
                self._data.pop(entry["key"], None)
            elif op == "clear":
                self._data.clear()

    def set(self, key: str, value: Any, ttl: float | None = None) -> None:
        """Persist a JSON-serializable value under key with an optional TTL in seconds."""
        with self._lock:
            _validate_key(key)
            _validate_ttl(ttl)
            now = self._clock()
            expires_at = now + float(ttl) if ttl is not None else None
            stored_value = copy.deepcopy(value)

            # Write-ahead: append to disk before mutating memory.
            self.wal.append(
                {
                    "op": "set",
                    "key": key,
                    "value": stored_value,
                    "expires_at": expires_at,
                    "ts": now,
                }
            )
            self._data[key] = (stored_value, expires_at)
            self._wal_entries += 1

    def get(self, key: str, default: Any = None) -> Any:
        """Return the stored value if present and unexpired, else default."""
        with self._lock:
            _validate_key(key)
            item = self._data.get(key)
            if item is None:
                return default

            value, expires_at = item
            if self._is_expired(expires_at, self._clock()):
                del self._data[key]
                return default

            return copy.deepcopy(value)

    def delete(self, key: str) -> bool:
        """Delete a live key and append a tombstone to the WAL; return True if deleted."""
        with self._lock:
            _validate_key(key)
            now = self._clock()
            self._purge_expired_key(key, now)
            if key not in self._data:
                return False

            self.wal.append({"op": "delete", "key": key, "ts": now})
            del self._data[key]
            self._wal_entries += 1
            return True

    def exists(self, key: str) -> bool:
        """Return True if key currently exists and has not expired."""
        with self._lock:
            _validate_key(key)
            self._purge_expired_key(key, self._clock())
            return key in self._data

    def ttl(self, key: str) -> float | None:
        """
        Return remaining seconds for an expiring key,
        -1.0 if the key exists with no expiration,
        or None if the key is missing or expired.
        """
        with self._lock:
            _validate_key(key)
            now = self._clock()
            self._purge_expired_key(key, now)
            item = self._data.get(key)
            if item is None:
                return None

            _value, expires_at = item
            if expires_at is None:
                return -1.0
            return max(0.0, expires_at - now)

    def keys(self, prefix: str = "") -> list[str]:
        """Return sorted live keys, optionally filtered by prefix."""
        with self._lock:
            self._purge_expired(self._clock())
            return sorted(key for key in self._data if key.startswith(prefix))

    def clear(self) -> int:
        """Remove all live keys and record a clear marker in the WAL."""
        with self._lock:
            now = self._clock()
            self._purge_expired(now)
            removed = len(self._data)
            if removed == 0:
                return 0

            self.wal.append({"op": "clear", "ts": now})
            self._data.clear()
            self._wal_entries += 1
            return removed

    def compact(self) -> dict[str, int]:
        """Rewrite the WAL with only live, unexpired keys to reclaim disk space."""
        with self._lock:
            now = self._clock()
            self._purge_expired(now)

            entries_before = self._wal_entries
            bytes_before = self.wal.size_bytes()

            snapshot_entries = [
                {
                    "op": "set",
                    "key": key,
                    "value": value,
                    "expires_at": expires_at,
                    "ts": now,
                }
                for key, (value, expires_at) in sorted(self._data.items())
            ]
            self.wal.rewrite(snapshot_entries)
            self._wal_entries = len(snapshot_entries)
            self._compactions += 1

            return {
                "keys_kept": len(snapshot_entries),
                "entries_before": entries_before,
                "entries_after": self._wal_entries,
                "bytes_before": bytes_before,
                "bytes_after": self.wal.size_bytes(),
            }

    def stats(self) -> dict[str, Any]:
        """Return current key count and WAL health metrics."""
        with self._lock:
            self._purge_expired(self._clock())
            return {
                "key_count": len(self._data),
                "wal_path": str(self.wal.path),
                "wal_entries": self._wal_entries,
                "wal_bytes": self.wal.size_bytes(),
                "skipped_corrupt": self._skipped_corrupt,
                "compactions": self._compactions,
            }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp_dir:
        wal_file = Path(tmp_dir) / "demo.wal"
        db = KVStore(wal_file)
        db.set("user:1", {"name": "Aarav", "role": "dev"})
        db.set("user:1", {"name": "Aarav", "role": "lead"})
        db.set("session:tmp", "abc123", ttl=60)
        db.set("temp", "gone")
        db.delete("temp")

        reopened = KVStore(wal_file)
        print("Recovered user:1 ->", reopened.get("user:1"))
        print("Session TTL (s)  ->", round(reopened.ttl("session:tmp") or 0, 1))
        print("Compaction       ->", reopened.compact())
