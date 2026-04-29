from __future__ import annotations

import os
import struct
import threading
from collections.abc import Iterable
from pathlib import Path
from zlib import crc32


BytesLike = bytes | str


class LSMTreeKV:
    """A small educational LSM-tree key-value store.

    This implementation favors readability over advanced performance features.
    """

    WAL_RECORD_HEADER = struct.Struct(">cII")
    WAL_RECORD_CRC = struct.Struct(">I")

    def __init__(
        self,
        data_dir: str | Path,
        *,
        max_key_size: int = 1 * 1024 * 1024,
        max_value_size: int = 1 * 1024 * 1024,
        memtable_limit_bytes: int = 4 * 1024 * 1024,
        compaction_threshold: int = 4,
        sync_on_write: bool = True,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.sstable_dir = self.data_dir / "sstables"
        self.wal_path = self.data_dir / "wal.log"

        self.max_key_size = max_key_size
        self.max_value_size = max_value_size
        self.memtable_limit_bytes = memtable_limit_bytes
        self.compaction_threshold = compaction_threshold
        self.sync_on_write = sync_on_write

        self._lock = threading.RLock()
        self._memtable: dict[bytes, bytes] = {}
        self._memtable_bytes = 0

        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.sstable_dir.mkdir(parents=True, exist_ok=True)

        self._sstables: list[Path] = self._load_sstable_list()
        self._next_sstable_id = self._derive_next_sstable_id()

        self._wal = open(self.wal_path, "ab+")
        self._replay_wal()

    def close(self) -> None:
        with self._lock:
            self._wal.flush()
            os.fsync(self._wal.fileno())
            self._wal.close()

    def store(self, key: BytesLike, value: BytesLike) -> None:
        key_b = self._to_bytes(key)
        value_b = self._to_bytes(value)
        self._validate_sizes(key_b, value_b)

        with self._lock:
            self._append_wal_put(key_b, value_b)

            old_value = self._memtable.get(key_b)
            if old_value is not None:
                self._memtable_bytes -= len(key_b) + len(old_value)

            self._memtable[key_b] = value_b
            self._memtable_bytes += len(key_b) + len(value_b)

            if self._memtable_bytes >= self.memtable_limit_bytes:
                self._flush_memtable_locked()

    def get(self, key: BytesLike) -> bytes | None:
        key_b = self._to_bytes(key)

        with self._lock:
            value = self._memtable.get(key_b)
            if value is not None:
                return value

            for sstable in reversed(self._sstables):
                value = self._get_from_sstable(sstable, key_b)
                if value is not None:
                    return value

        return None

    def read(self, start: BytesLike, end: BytesLike, limit: int | None = None) -> list[tuple[bytes, bytes]]:
        start_b = self._to_bytes(start)
        end_b = self._to_bytes(end)

        if start_b > end_b:
            raise ValueError("start key must be <= end key")

        with self._lock:
            merged: dict[bytes, bytes] = {}

            for sstable in self._sstables:
                for k, v in self._iter_sstable_records(sstable):
                    if start_b <= k < end_b:
                        merged[k] = v

            for k, v in self._memtable.items():
                if start_b <= k < end_b:
                    merged[k] = v

            items = sorted(merged.items(), key=lambda kv: kv[0])
            if limit is not None:
                return items[:limit]
            return items

    def force_flush(self) -> None:
        with self._lock:
            if self._memtable:
                self._flush_memtable_locked()

    def _to_bytes(self, value: BytesLike) -> bytes:
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            return value.encode("utf-8")
        raise TypeError("key/value must be bytes or str")

    def _validate_sizes(self, key: bytes, value: bytes) -> None:
        if len(key) > self.max_key_size:
            raise ValueError(f"key exceeds max size ({self.max_key_size} bytes)")
        if len(value) > self.max_value_size:
            raise ValueError(f"value exceeds max size ({self.max_value_size} bytes)")

    def _load_sstable_list(self) -> list[Path]:
        return sorted(self.sstable_dir.glob("*.sst"))

    def _derive_next_sstable_id(self) -> int:
        max_id = -1
        for path in self._sstables:
            try:
                file_id = int(path.stem)
                max_id = max(max_id, file_id)
            except ValueError:
                continue
        return max_id + 1

    def _append_wal_put(self, key: bytes, value: bytes) -> None:
        payload = key + value
        header = self.WAL_RECORD_HEADER.pack(b"P", len(key), len(value))
        checksum = self.WAL_RECORD_CRC.pack(crc32(header + payload) & 0xFFFFFFFF)
        self._wal.write(header)
        self._wal.write(payload)
        self._wal.write(checksum)
        self._wal.flush()
        if self.sync_on_write:
            os.fsync(self._wal.fileno())

    def _replay_wal(self) -> None:
        self._wal.flush()
        self._wal.seek(0)

        while True:
            header = self._wal.read(self.WAL_RECORD_HEADER.size)
            if not header:
                break
            if len(header) < self.WAL_RECORD_HEADER.size:
                break

            op, key_len, value_len = self.WAL_RECORD_HEADER.unpack(header)
            payload_size = key_len + value_len
            payload = self._wal.read(payload_size)
            if len(payload) < payload_size:
                break

            checksum = self._wal.read(self.WAL_RECORD_CRC.size)
            if len(checksum) < self.WAL_RECORD_CRC.size:
                break

            (expected_crc,) = self.WAL_RECORD_CRC.unpack(checksum)
            actual_crc = crc32(header + payload) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                break

            if op == b"P":
                key = payload[:key_len]
                value = payload[key_len:]
                old_value = self._memtable.get(key)
                if old_value is not None:
                    self._memtable_bytes -= len(key) + len(old_value)
                self._memtable[key] = value
                self._memtable_bytes += len(key) + len(value)

        self._wal.seek(0, os.SEEK_END)

    def _flush_memtable_locked(self) -> None:
        if not self._memtable:
            return

        items = sorted(self._memtable.items(), key=lambda kv: kv[0])
        sstable_path = self.sstable_dir / f"{self._next_sstable_id:020d}.sst"
        self._next_sstable_id += 1

        with open(sstable_path, "wb") as out:
            for key, value in items:
                out.write(struct.pack(">II", len(key), len(value)))
                out.write(key)
                out.write(value)

        self._sstables.append(sstable_path)
        self._memtable.clear()
        self._memtable_bytes = 0

        self._wal.close()
        self._wal = open(self.wal_path, "wb")
        self._wal.flush()
        os.fsync(self._wal.fileno())
        self._wal.close()
        self._wal = open(self.wal_path, "ab+")

        if len(self._sstables) >= self.compaction_threshold:
            self._compact_locked()

    def _iter_sstable_records(self, sstable_path: Path) -> Iterable[tuple[bytes, bytes]]:
        with open(sstable_path, "rb") as f:
            while True:
                lens = f.read(8)
                if not lens:
                    return
                if len(lens) < 8:
                    return

                key_len, value_len = struct.unpack(">II", lens)
                key = f.read(key_len)
                value = f.read(value_len)
                if len(key) < key_len or len(value) < value_len:
                    return
                yield key, value

    def _get_from_sstable(self, sstable_path: Path, key: bytes) -> bytes | None:
        for k, v in self._iter_sstable_records(sstable_path):
            if k == key:
                return v
        return None

    def _compact_locked(self) -> None:
        merged: dict[bytes, bytes] = {}
        for sstable in self._sstables:
            for key, value in self._iter_sstable_records(sstable):
                merged[key] = value

        compacted_path = self.sstable_dir / f"{self._next_sstable_id:020d}.sst"
        self._next_sstable_id += 1

        with open(compacted_path, "wb") as out:
            for key, value in sorted(merged.items(), key=lambda kv: kv[0]):
                out.write(struct.pack(">II", len(key), len(value)))
                out.write(key)
                out.write(value)

        for old in self._sstables:
            old.unlink(missing_ok=True)

        self._sstables = [compacted_path]
