"""
downloader.py - Request Handler and Audio Downloader Module

Manages bounded queue-based audio downloading, request deduplication,
streaming downloads with timeouts, atomic writes, retries, and strict 360-second duration enforcement.
"""

import os
import time
import queue
import urllib.request
import urllib.parse
import threading
import shutil
from typing import Optional, Dict, Any, Callable, Tuple, List

from audio_cache import AudioCacheManager, get_cache_manager
from audio_validator import (
    validate_and_enforce_duration,
    sanitize_filename,
    MAX_AUDIO_DURATION_SEC,
    DurationLimitExceededError,
    InvalidAudioFormatError
)

# Configuration defaults
DEFAULT_MAX_CONCURRENT_DOWNLOADS = int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "2"))
DEFAULT_DOWNLOAD_TIMEOUT_SEC = int(os.getenv("DOWNLOAD_TIMEOUT_SEC", "30"))
DEFAULT_DOWNLOAD_RETRIES = int(os.getenv("DOWNLOAD_RETRIES", "2"))
DEFAULT_ALLOW_AUDIO_TRIM = os.getenv("ALLOW_AUDIO_TRIM", "true").lower() in ("1", "true", "yes")

# Maximum download size in bytes (~100 MB max for any candidate audio asset)
MAX_FILE_BYTES_LIMIT = 100 * 1024 * 1024


class DownloadTask:
    """Represents a queued song download/validation request."""

    def __init__(
        self,
        source_url_or_path: str,
        title: str = "",
        on_complete: Optional[Callable[[Optional[str], Optional[str]], None]] = None,
        retries_left: int = DEFAULT_DOWNLOAD_RETRIES
    ):
        self.source = source_url_or_path.strip()
        self.title = title.strip()
        self.on_complete = on_complete
        self.retries_left = retries_left
        self.created_at = time.time()
        self.completed_event = threading.Event()
        self.result_path: Optional[str] = None
        self.error: Optional[str] = None


class AudioDownloader:
    """
    Queue-based audio downloader with deduplication, bounded concurrency,
    and duration validation.
    """

    def __init__(
        self,
        cache_manager: Optional[AudioCacheManager] = None,
        max_concurrent: int = DEFAULT_MAX_CONCURRENT_DOWNLOADS,
        timeout_sec: int = DEFAULT_DOWNLOAD_TIMEOUT_SEC,
        allow_trim: bool = DEFAULT_ALLOW_AUDIO_TRIM
    ):
        self.cache = cache_manager or get_cache_manager()
        self.max_concurrent = max(1, max_concurrent)
        self.timeout_sec = timeout_sec
        self.allow_trim = allow_trim

        self._queue = queue.Queue()
        self._in_flight_lock = threading.Lock()
        # Maps cache_key -> list of callbacks waiting for the download
        self._in_flight: Dict[str, List[DownloadTask]] = {}

        self._stop_event = threading.Event()
        self._workers = []
        for i in range(self.max_concurrent):
            t = threading.Thread(target=self._worker_loop, name=f"DownloaderWorker-{i+1}", daemon=True)
            t.start()
            self._workers.append(t)

    # -----------------------------------------------------------------------
    # Public Request Handler API
    # -----------------------------------------------------------------------
    def submit_request(
        self,
        source_url_or_path: str,
        title: str = "",
        on_complete: Optional[Callable[[Optional[str], Optional[str]], None]] = None
    ) -> DownloadTask:
        """
        Submits a song request.
        If already in cache, completes immediately without re-downloading.
        If already in-flight, attaches callback to the existing download.
        Otherwise enqueues a new download task.
        """
        task = DownloadTask(source_url_or_path, title=title, on_complete=on_complete)
        source = task.source

        # 1. Local file fast-path
        if os.path.isfile(source):
            self._handle_local_file(task)
            return task

        # 2. Check existing cache (Deduplication requirement)
        key = self.cache.generate_key(source)
        cached = self.cache.get(source)
        if cached and cached.get("file_path") and os.path.isfile(cached["file_path"]):
            print(f"[Downloader] Cache Hit for {source} -> {os.path.basename(cached['file_path'])}")
            task.result_path = cached["file_path"]
            task.completed_event.set()
            if task.on_complete:
                try:
                    task.on_complete(task.result_path, None)
                except Exception as e:
                    print(f"[Downloader Callback Error] {e}")
            return task

        # 3. Check in-flight downloads (prevent duplicate concurrent download)
        with self._in_flight_lock:
            if key in self._in_flight:
                print(f"[Downloader] Request already in-flight for {source}. Attaching to existing task.")
                self._in_flight[key].append(task)
                return task
            self._in_flight[key] = [task]

        # 4. Enqueue task for worker
        self._queue.put(task)
        return task

    def request_sync(self, source_url_or_path: str, title: str = "", timeout: Optional[float] = None) -> Tuple[Optional[str], Optional[str]]:
        """
        Synchronous helper: submits request and waits until completion or timeout.
        Returns (filepath, error_message).
        """
        task = self.submit_request(source_url_or_path, title=title)
        wait_time = timeout or (self.timeout_sec * 2)
        done = task.completed_event.wait(timeout=wait_time)
        if not done:
            return None, f"Request timed out after {wait_time}s"
        return task.result_path, task.error

    # -----------------------------------------------------------------------
    # Local File Preparation
    # -----------------------------------------------------------------------
    def _handle_local_file(self, task: DownloadTask):
        """Validates existing local audio file against 360-second limit and registers in cache."""
        source = task.source
        try:
            key = self.cache.generate_key(source)
            dest_filename = f"{key[:16]}_{sanitize_filename(os.path.basename(source))}"
            dest_path = os.path.join(self.cache.cache_dir, dest_filename)

            # Validate or safely trim to 360 seconds
            is_valid, final_path, duration = validate_and_enforce_duration(
                source,
                target_path=dest_path,
                allow_trim=self.allow_trim,
                max_duration=MAX_AUDIO_DURATION_SEC
            )

            file_size = os.path.getsize(final_path)
            self.cache.register_download_complete(
                key=key,
                final_path=final_path,
                duration=duration,
                file_size=file_size,
                title=task.title or os.path.splitext(os.path.basename(source))[0]
            )
            task.result_path = final_path
        except Exception as e:
            task.error = str(e)
            print(f"[Downloader Error] Local file validation failed for {source}: {e}")
        finally:
            task.completed_event.set()
            if task.on_complete:
                try:
                    task.on_complete(task.result_path, task.error)
                except Exception:
                    pass

    # -----------------------------------------------------------------------
    # Worker Loop
    # -----------------------------------------------------------------------
    def _worker_loop(self):
        while not self._stop_event.is_set():
            try:
                task: DownloadTask = self._queue.get(timeout=1.0)
            except queue.Empty:
                continue

            self._process_download(task)
            self._queue.task_done()

    def _process_download(self, task: DownloadTask):
        source = task.source
        key = self.cache.generate_key(source)
        temp_filename = f"{key[:16]}_{int(time.time())}.tmp"
        temp_path = os.path.join(self.cache.cache_dir, temp_filename)

        final_filename = f"{key[:16]}_{sanitize_filename(os.path.basename(urllib.parse.urlparse(source).path) or 'stream.mp3')}"
        final_path = os.path.join(self.cache.cache_dir, final_filename)

        self.cache.register_download_start(source, temp_path)

        success = False
        err_msg = ""

        try:
            print(f"[Downloader] Downloading {source} -> {temp_filename}...")
            self._download_http(source, temp_path)

            # Validate against strict 360s duration limit
            is_valid, validated_path, duration = validate_and_enforce_duration(
                temp_path,
                target_path=final_path,
                allow_trim=self.allow_trim,
                max_duration=MAX_AUDIO_DURATION_SEC
            )

            file_size = os.path.getsize(validated_path)
            title = task.title or os.path.splitext(os.path.basename(final_path))[0]
            self.cache.register_download_complete(
                key=key,
                final_path=validated_path,
                duration=duration,
                file_size=file_size,
                title=title
            )

            task.result_path = validated_path
            success = True
            print(f"[Downloader] Completed: {os.path.basename(validated_path)} ({duration:.1f}s, {file_size // 1024} KB)")

        except (DurationLimitExceededError, InvalidAudioFormatError) as e:
            err_msg = str(e)
            print(f"[Downloader Duration/Format Reject] {source}: {e}")
            self.cache.register_download_failed(key, err_msg)
            # Remove partial files
            for p in (temp_path, final_path):
                if os.path.exists(p):
                    try:
                        os.remove(p)
                    except OSError:
                        pass

        except Exception as e:
            err_msg = f"{type(e).__name__}: {e}"
            print(f"[Downloader Network Error] {source} (retries left: {task.retries_left}): {err_msg}")
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except OSError:
                    pass

            if task.retries_left > 0:
                task.retries_left -= 1
                time.sleep(1.5)
                # Re-queue task
                self._queue.put(task)
                return
            else:
                self.cache.register_download_failed(key, err_msg)

        # Notify all waiting tasks for this key
        task.error = err_msg if not success else None
        with self._in_flight_lock:
            waiters = self._in_flight.pop(key, [task])

        for waiter in waiters:
            waiter.result_path = task.result_path
            waiter.error = task.error
            waiter.completed_event.set()
            if waiter.on_complete:
                try:
                    waiter.on_complete(waiter.result_path, waiter.error)
                except Exception:
                    pass

    # -----------------------------------------------------------------------
    # Streaming HTTP Download with Safety Limits
    # -----------------------------------------------------------------------
    def _download_http(self, url: str, target_temp: str):
        """Downloads URL in 64KB chunks with Content-Length check and timeout."""
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 RadioDownloader/2.0"
        }
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
            # Check content-length if provided
            content_length = resp.headers.get("Content-Length")
            if content_length:
                try:
                    cl = int(content_length)
                    if cl > MAX_FILE_BYTES_LIMIT:
                        raise InvalidAudioFormatError(f"Remote file exceeds size limit: {cl} bytes > {MAX_FILE_BYTES_LIMIT}")
                except (ValueError, TypeError):
                    pass

            total_read = 0
            with open(target_temp, "wb") as f:
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    f.write(chunk)
                    total_read += len(chunk)
                    if total_read > MAX_FILE_BYTES_LIMIT:
                        raise InvalidAudioFormatError(f"Stream exceeded safety size limit of {MAX_FILE_BYTES_LIMIT} bytes")

        if total_read < 1024:
            raise InvalidAudioFormatError("Downloaded file too small to be a valid audio track (<1KB)")

    def shutdown(self):
        """Shuts down downloader worker threads cleanly."""
        self._stop_event.set()
        for w in self._workers:
            if w.is_alive():
                w.join(timeout=1.5)
