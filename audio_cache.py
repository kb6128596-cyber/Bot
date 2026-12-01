"""
audio_cache.py - Dedicated Audio Cache Manager

Manages audio caching, metadata tracking, LRU eviction, retention expiry,
and active playback protection to guarantee no actively streaming file is ever deleted.
"""

import os
import time
import json
import hashlib
import threading
import shutil
from typing import Dict, Any, Optional, List

# Default Configuration
DEFAULT_CACHE_DIR = os.getenv("CACHE_DIR", "./audio_cache")
DEFAULT_MAX_CACHE_SIZE_MB = int(os.getenv("MAX_CACHE_SIZE_MB", "500"))
DEFAULT_RETENTION_SECONDS = int(os.getenv("CACHE_RETENTION_SECONDS", str(7 * 86400)))  # 7 days
DEFAULT_CLEANUP_INTERVAL_SEC = int(os.getenv("CACHE_CLEANUP_INTERVAL_SEC", "60"))     # 60s


class AudioCacheManager:
    """
    Thread-safe Audio Cache Manager with LRU eviction and active playback protection.
    """

    def __init__(
        self,
        cache_dir: str = DEFAULT_CACHE_DIR,
        max_size_mb: int = DEFAULT_MAX_CACHE_SIZE_MB,
        retention_seconds: int = DEFAULT_RETENTION_SECONDS,
        cleanup_interval_sec: int = DEFAULT_CLEANUP_INTERVAL_SEC
    ):
        self.cache_dir = os.path.abspath(cache_dir)
        self.max_size_bytes = max_size_mb * 1024 * 1024
        self.retention_seconds = retention_seconds
        self.cleanup_interval_sec = cleanup_interval_sec
        self.metadata_file = os.path.join(self.cache_dir, "cache_metadata.json")

        os.makedirs(self.cache_dir, exist_ok=True)

        self._lock = threading.Lock()
        # Active file locks: set of cache_keys currently being played or actively downloaded
        self._active_keys = set()
        self._entries: Dict[str, Dict[str, Any]] = {}

        self._load_metadata()
        self._clean_orphans_and_temp()

        # Background worker for periodic cleanup
        self._stop_event = threading.Event()
        self._worker_thread = threading.Thread(target=self._periodic_cleanup_loop, daemon=True)
        self._worker_thread.start()

    # -----------------------------------------------------------------------
    # Key Generation
    # -----------------------------------------------------------------------
    @staticmethod
    def generate_key(source_url_or_id: str) -> str:
        """Returns a deterministic SHA256 hex string for a given source URL or song ID."""
        cleaned = source_url_or_id.strip().lower()
        return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()

    # -----------------------------------------------------------------------
    # Metadata Persistence
    # -----------------------------------------------------------------------
    def _load_metadata(self):
        with self._lock:
            if os.path.isfile(self.metadata_file):
                try:
                    with open(self.metadata_file, "r", encoding="utf-8") as f:
                        data = json.load(f)
                        if isinstance(data, dict):
                            self._entries = data
                except Exception as e:
                    print(f"[Cache Warning] Failed to load metadata: {e}. Starting fresh.")
                    self._entries = {}

    def _save_metadata(self):
        """Must be called under self._lock."""
        try:
            tmp_path = self.metadata_file + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self._entries, f, indent=2)
            if os.path.exists(self.metadata_file):
                try:
                    os.remove(self.metadata_file)
                except OSError:
                    pass
            shutil.move(tmp_path, self.metadata_file)
        except Exception as e:
            print(f"[Cache Warning] Failed to save metadata: {e}")

    # -----------------------------------------------------------------------
    # Active Playback Locks (Crucial Requirement)
    # -----------------------------------------------------------------------
    def acquire_active(self, key_or_source: str):
        """Marks a cache entry as actively in use (playing or downloading). Protected from deletion."""
        key = self.generate_key(key_or_source) if len(key_or_source) != 64 else key_or_source
        with self._lock:
            self._active_keys.add(key)
            self.touch(key)

    def release_active(self, key_or_source: str):
        """Releases the active usage lock so the file may be evicted if necessary in the future."""
        key = self.generate_key(key_or_source) if len(key_or_source) != 64 else key_or_source
        with self._lock:
            self._active_keys.discard(key)
            self.touch(key)

    def is_active(self, key_or_source: str) -> bool:
        """Checks if a cache entry is currently locked by active playback or downloading."""
        key = self.generate_key(key_or_source) if len(key_or_source) != 64 else key_or_source
        with self._lock:
            return key in self._active_keys

    # -----------------------------------------------------------------------
    # Cache Queries & Operations
    # -----------------------------------------------------------------------
    def get(self, source_url_or_id: str) -> Optional[Dict[str, Any]]:
        """Returns the cache entry if file exists on disk and is ready, else None."""
        key = self.generate_key(source_url_or_id)
        with self._lock:
            entry = self._entries.get(key)
            if not entry:
                return None
            path = entry.get("file_path")
            if not path or not os.path.isfile(path):
                # File deleted from disk externally; remove entry
                self._entries.pop(key, None)
                self._save_metadata()
                return None
            if entry.get("status") != "completed":
                return None
            # Update last accessed
            entry["last_accessed"] = time.time()
            self._save_metadata()
            return dict(entry)

    def touch(self, key_or_source: str):
        """Updates last_accessed timestamp for LRU sorting."""
        key = self.generate_key(key_or_source) if len(key_or_source) != 64 else key_or_source
        if key in self._entries:
            self._entries[key]["last_accessed"] = time.time()
            self._save_metadata()

    def register_download_start(self, source_url: str, temp_path: str) -> str:
        """Registers an in-progress download to prevent duplicate simultaneous fetches."""
        key = self.generate_key(source_url)
        with self._lock:
            self._active_keys.add(key)
            self._entries[key] = {
                "key": key,
                "source": source_url,
                "file_path": temp_path,
                "duration": 0.0,
                "file_size": 0,
                "last_accessed": time.time(),
                "created_at": time.time(),
                "status": "downloading",
                "error": None
            }
            self._save_metadata()
        return key

    def register_download_complete(
        self,
        key: str,
        final_path: str,
        duration: float,
        file_size: int,
        title: str = ""
    ):
        """Commits a successfully downloaded and validated audio file to cache."""
        with self._lock:
            self._entries[key] = {
                "key": key,
                "source": self._entries.get(key, {}).get("source", key),
                "title": title,
                "file_path": os.path.abspath(final_path),
                "duration": round(duration, 3),
                "file_size": file_size,
                "last_accessed": time.time(),
                "created_at": self._entries.get(key, {}).get("created_at", time.time()),
                "status": "completed",
                "error": None
            }
            self._active_keys.discard(key)
            self._save_metadata()
            # Enforce size limit after committing new file
            self._enforce_size_limit_locked()

    def register_download_failed(self, key: str, error_msg: str):
        """Records a failed download and releases lock."""
        with self._lock:
            if key in self._entries:
                self._entries[key]["status"] = "failed"
                self._entries[key]["error"] = error_msg
                self._entries[key]["last_accessed"] = time.time()
            self._active_keys.discard(key)
            self._save_metadata()

    # -----------------------------------------------------------------------
    # LRU Eviction & Expiry
    # -----------------------------------------------------------------------
    def _enforce_size_limit_locked(self) -> int:
        """
        Removes least recently used (LRU) inactive files until total cache size <= max_size_bytes.
        Never evicts active files! Returns count of evicted files.
        """
        total_size = sum(
            e.get("file_size", 0) for e in self._entries.values()
            if e.get("status") == "completed" and os.path.isfile(e.get("file_path", ""))
        )
        if total_size <= self.max_size_bytes:
            return 0

        # Sort candidate entries by last_accessed ascending (oldest first)
        candidates: List[Dict[str, Any]] = [
            e for e in self._entries.values()
            if e.get("key") not in self._active_keys
            and e.get("status") in ("completed", "failed")
        ]
        candidates.sort(key=lambda x: x.get("last_accessed", 0))

        evicted_count = 0
        for entry in candidates:
            if total_size <= self.max_size_bytes:
                break
            key = entry["key"]
            if key in self._active_keys:
                continue
            path = entry.get("file_path")
            fsize = entry.get("file_size", 0)

            if path and os.path.isfile(path):
                try:
                    os.remove(path)
                    print(f"[Cache Eviction] Removed LRU file: {os.path.basename(path)} ({fsize // 1024} KB)")
                except OSError as e:
                    print(f"[Cache Warning] Failed to delete {path}: {e}")

            total_size -= fsize
            self._entries.pop(key, None)
            evicted_count += 1

        if evicted_count > 0:
            self._save_metadata()
        return evicted_count

    def cleanup_expired(self, retention_seconds: Optional[int] = None) -> int:
        """
        Deletes files that have not been played or accessed within the retention period.
        Never deletes active files.
        """
        retention = retention_seconds if retention_seconds is not None else self.retention_seconds
        cutoff = time.time() - retention
        evicted = 0

        with self._lock:
            keys_to_remove = []
            for key, entry in self._entries.items():
                if key in self._active_keys:
                    continue
                last_acc = entry.get("last_accessed", 0)
                if last_acc < cutoff:
                    path = entry.get("file_path")
                    if path and os.path.isfile(path):
                        try:
                            os.remove(path)
                            print(f"[Cache Retention] Expired file deleted: {os.path.basename(path)}")
                        except OSError as e:
                            print(f"[Cache Warning] Failed to delete expired file {path}: {e}")
                    keys_to_remove.append(key)
                    evicted += 1

            for key in keys_to_remove:
                self._entries.pop(key, None)

            if evicted > 0:
                self._save_metadata()
        return evicted

    def _clean_orphans_and_temp(self):
        """Cleans up leftover .tmp files, partial downloads, and orphaned files in cache dir."""
        try:
            for fname in os.listdir(self.cache_dir):
                if fname == "cache_metadata.json":
                    continue
                fpath = os.path.join(self.cache_dir, fname)
                if fname.endswith((".tmp", ".trim.tmp.mp3", ".part")):
                    try:
                        os.remove(fpath)
                        print(f"[Cache Cleanup] Removed incomplete download artifact: {fname}")
                    except OSError:
                        pass
        except Exception as e:
            print(f"[Cache Warning] Orphan clean error: {e}")

    def _periodic_cleanup_loop(self):
        """Runs in background: enforces size limit, cleans retention expiry, cleans temp files."""
        while not self._stop_event.is_set():
            try:
                with self._lock:
                    self._enforce_size_limit_locked()
                self.cleanup_expired()
                self._clean_orphans_and_temp()
            except Exception as e:
                print(f"[Cache Worker Error] {e}")

            # Sleep in small increments for responsive shutdown
            for _ in range(self.cleanup_interval_sec * 10):
                if self._stop_event.is_set():
                    break
                time.sleep(0.1)

    def shutdown(self):
        """Stops the background cleanup worker cleanly."""
        self._stop_event.set()
        if self._worker_thread.is_alive():
            self._worker_thread.join(timeout=2)

    # -----------------------------------------------------------------------
    # Statistics for API & Diagnostics
    # -----------------------------------------------------------------------
    def get_stats(self) -> Dict[str, Any]:
        """Returns statistics about current cache state."""
        with self._lock:
            total_size = sum(
                e.get("file_size", 0) for e in self._entries.values()
                if e.get("status") == "completed" and os.path.isfile(e.get("file_path", ""))
            )
            count = sum(
                1 for e in self._entries.values()
                if e.get("status") == "completed" and os.path.isfile(e.get("file_path", ""))
            )
            return {
                "cache_dir": self.cache_dir,
                "file_count": count,
                "total_size_bytes": total_size,
                "total_size_mb": round(total_size / (1024 * 1024), 2),
                "max_size_mb": round(self.max_size_bytes / (1024 * 1024), 2),
                "usage_percent": round((total_size / max(1, self.max_size_bytes)) * 100, 1),
                "active_locks": len(self._active_keys),
                "retention_days": round(self.retention_seconds / 86400, 1)
            }


# Global singleton instance for shared usage
_cache_instance: Optional[AudioCacheManager] = None
_instance_lock = threading.Lock()

def get_cache_manager(
    cache_dir: str = DEFAULT_CACHE_DIR,
    max_size_mb: int = DEFAULT_MAX_CACHE_SIZE_MB,
    retention_seconds: int = DEFAULT_RETENTION_SECONDS
) -> AudioCacheManager:
    global _cache_instance
    with _instance_lock:
        if _cache_instance is None:
            _cache_instance = AudioCacheManager(
                cache_dir=cache_dir,
                max_size_mb=max_size_mb,
                retention_seconds=retention_seconds
            )
        return _cache_instance
