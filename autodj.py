"""
autodj.py - AutoDJ Playlist and Song Request Manager

Integrates AutoDJ rotation playlist, user request priority queue,
periodic playlist synchronization, cache budget reconciliation, and fallback handling.
"""

import os
import time
import random
import threading
from typing import Optional, List, Dict, Any, Tuple
from audio_cache import AudioCacheManager, get_cache_manager
from downloader import AudioDownloader

DEFAULT_PLAYLIST_SYNC_INTERVAL_SEC = int(os.getenv("PLAYLIST_SYNC_INTERVAL_SEC", "15"))
DEFAULT_PRECACHE_WINDOW = int(os.getenv("AUTODJ_PRECACHE_WINDOW", "5"))
ALLOWED_AUDIO_EXTENSIONS = ('.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac')


class AutoDJManager:
    """
    Manages AutoDJ playlist rotation, user-requested song priority queue,
    cache reconciliation, and active track provision.
    """

    def __init__(
        self,
        music_dir: str,
        downloader: AudioDownloader,
        cache_manager: Optional[AudioCacheManager] = None,
        sync_interval_sec: int = DEFAULT_PLAYLIST_SYNC_INTERVAL_SEC,
        relay_url: str = "",
        precache_window: int = DEFAULT_PRECACHE_WINDOW
    ):
        self.music_dir = os.path.abspath(music_dir)
        self.downloader = downloader
        self.cache = cache_manager or downloader.cache
        self.sync_interval_sec = sync_interval_sec
        self.relay_url = relay_url.strip()
        self.precache_window = max(1, precache_window)

        os.makedirs(self.music_dir, exist_ok=True)

        self._lock = threading.Lock()
        # High-priority user request queue: list of dicts {source, title, requested_by, added_at}
        self._user_requests: List[Dict[str, Any]] = []
        # AutoDJ rotation playlist: list of filepaths
        self._playlist: List[str] = []
        self._playlist_index = 0
        self._known_mtimes: Dict[str, float] = {}

        # Currently playing track info
        self._current_track: Optional[Dict[str, Any]] = None

        self._stop_event = threading.Event()

        # Initial playlist load & reconciliation
        self.sync_playlist(force=True)

        # Background playlist monitoring thread
        self._sync_thread = threading.Thread(target=self._playlist_sync_loop, daemon=True)
        self._sync_thread.start()

    # -----------------------------------------------------------------------
    # Song Request Queue (High Priority)
    # -----------------------------------------------------------------------
    def add_user_request(self, source_url_or_path: str, title: str = "", requested_by: str = "listener") -> Tuple[bool, str]:
        """
        Accepts a song request from users or API and adds it to the high-priority queue.
        Enqueues immediate download/validation with downloader.
        """
        source = source_url_or_path.strip()
        if not source:
            return False, "Empty song request source"

        item = {
            "source": source,
            "title": title or os.path.splitext(os.path.basename(source))[0],
            "requested_by": requested_by,
            "added_at": time.time(),
            "status": "queued"
        }

        # Submit to downloader ahead of time so it prepares in cache
        self.downloader.submit_request(source, title=item["title"])

        with self._lock:
            # Check for duplicate in queue
            for req in self._user_requests:
                if req["source"] == source and req["status"] in ("queued", "ready"):
                    return True, "Song is already in the playback queue."
            self._user_requests.append(item)

        print(f"[AutoDJ] User song request accepted: {item['title']} (by {requested_by})")
        return True, "Song request added to queue."

    def get_queue(self) -> List[Dict[str, Any]]:
        """Returns the current list of upcoming queued song requests."""
        with self._lock:
            return [dict(item) for item in self._user_requests]

    def get_current_track(self) -> Optional[Dict[str, Any]]:
        """Returns metadata about the currently playing song."""
        with self._lock:
            return dict(self._current_track) if self._current_track else None

    # -----------------------------------------------------------------------
    # Playlist Synchronization & Cache Reconciliation
    # -----------------------------------------------------------------------
    def sync_playlist(self, force: bool = False):
        """
        Scans music_dir for new, changed, or removed songs.
        Reconciles with cache manager in a sliding window to respect cache size.
        """
        if not os.path.isdir(self.music_dir):
            return

        current_files = []
        changes_detected = force

        try:
            for root, _, files in os.walk(self.music_dir):
                for f in sorted(files):
                    if f.startswith('.'):
                        continue
                    if f.lower().endswith(ALLOWED_AUDIO_EXTENSIONS):
                        full_path = os.path.join(root, f)
                        current_files.append(full_path)
                        mtime = os.path.getmtime(full_path)
                        if self._known_mtimes.get(full_path) != mtime:
                            changes_detected = True
                            self._known_mtimes[full_path] = mtime
        except Exception as e:
            print(f"[AutoDJ Sync Error] {e}")
            return

        # Check for deleted files
        for old_file in list(self._known_mtimes.keys()):
            if old_file not in current_files:
                changes_detected = True
                self._known_mtimes.pop(old_file, None)

        if changes_detected or not self._playlist:
            with self._lock:
                self._playlist = list(current_files)
                if self._playlist_index >= len(self._playlist):
                    self._playlist_index = 0
            print(f"[AutoDJ Sync] Playlist synchronized: {len(current_files)} tracks available.")

        # Reconcile cache for upcoming tracks (Smart sliding window cache preparation)
        self._prepare_upcoming_cache()

    def _prepare_upcoming_cache(self):
        """
        Prepares upcoming songs in cache without blindly downloading 10,000 files.
        Checks cache capacity before preparing.
        """
        with self._lock:
            if not self._playlist:
                return
            total = len(self._playlist)
            idx = self._playlist_index
            # Pick next N tracks in rotation window
            window = [self._playlist[(idx + i) % total] for i in range(min(self.precache_window, total))]

        for track_path in window:
            if not os.path.isfile(track_path):
                continue
            # If not yet cached, asynchronously prepare in cache
            if not self.cache.get(track_path):
                self.downloader.submit_request(track_path)

    def _playlist_sync_loop(self):
        """Periodic background thread to monitor playlist changes."""
        while not self._stop_event.is_set():
            try:
                self.sync_playlist(force=False)
            except Exception as e:
                print(f"[AutoDJ Loop Error] {e}")

            for _ in range(self.sync_interval_sec * 10):
                if self._stop_event.is_set():
                    break
                time.sleep(0.1)

    # -----------------------------------------------------------------------
    # Next Track Provider for Streaming Pipeline
    # -----------------------------------------------------------------------
    def get_next_track(self, timeout_sec: float = 8.0) -> Optional[Tuple[str, str, bool]]:
        """
        Returns the next audio target for the streaming pipeline:
        Returns: (filepath_or_url, title, is_stream) or None if no tracks available.
        Automatically acquires active lock in CacheManager to prevent eviction during playback!
        """
        # 1. External Relay Source (if configured)
        if self.relay_url:
            return self.relay_url, "External Audio Stream", True

        # 2. Check high-priority user request queue
        with self._lock:
            req_item = None
            if self._user_requests:
                req_item = self._user_requests.pop(0)

        if req_item:
            source = req_item["source"]
            title = req_item["title"]
            print(f"[AutoDJ] Processing priority request: {title} ({source})")

            # Try to get from cache or download synchronously with timeout
            cached = self.cache.get(source)
            if cached and cached.get("file_path") and os.path.isfile(cached["file_path"]):
                ready_path = cached["file_path"]
            else:
                ready_path, err = self.downloader.request_sync(source, title=title, timeout=timeout_sec)
                if err or not ready_path:
                    print(f"[AutoDJ Request Failed] {source}: {err}. Falling back to playlist.")
                    ready_path = None

            if ready_path and os.path.isfile(ready_path):
                key = self.cache.generate_key(source)
                self.cache.acquire_active(key)
                with self._lock:
                    self._current_track = {
                        "path": ready_path,
                        "title": title,
                        "key": key,
                        "is_request": True,
                        "started_at": time.time()
                    }
                return ready_path, title, False

        # 3. Standard AutoDJ Rotation Playlist
        with self._lock:
            if not self._playlist:
                return None
            track_path = self._playlist[self._playlist_index]
            self._playlist_index = (self._playlist_index + 1) % len(self._playlist)

        title = os.path.splitext(os.path.basename(track_path))[0]

        # Check if already cached & validated
        cached = self.cache.get(track_path)
        if cached and cached.get("file_path") and os.path.isfile(cached["file_path"]):
            final_path = cached["file_path"]
            key = cached["key"]
        else:
            # Prepare and validate track
            final_path, err = self.downloader.request_sync(track_path, title=title, timeout=timeout_sec)
            if not final_path or not os.path.isfile(final_path):
                # Direct fallback if validation/caching failed
                final_path = track_path
                key = self.cache.generate_key(track_path)
            else:
                key = self.cache.generate_key(track_path)

        self.cache.acquire_active(key)
        with self._lock:
            self._current_track = {
                "path": final_path,
                "title": title,
                "key": key,
                "is_request": False,
                "started_at": time.time()
            }

        # Trigger pre-cache for upcoming tracks in background
        threading.Thread(target=self._prepare_upcoming_cache, daemon=True).start()

        return final_path, title, False

    def finish_track(self, key_or_source: str):
        """Called by streaming pipeline when track finishes playback to release cache active lock."""
        self.cache.release_active(key_or_source)
        with self._lock:
            self._current_track = None

    def shutdown(self):
        """Stops background playlist synchronization."""
        self._stop_event.set()
        if self._sync_thread.is_alive():
            self._sync_thread.join(timeout=1.5)
