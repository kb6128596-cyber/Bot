"""
stream_pipeline.py - Single Stream Connection and PCM Audio Pipeline

Maintains one single persistent encoder and streaming connection to the Icecast server.
Feeds raw PCM (44.1kHz 16-bit stereo) through an internal buffer with real-time pacing
and silence padding so song transitions never interrupt the active listener stream.
Completely separated from downloading, caching, and HTTP requests.
"""

import sys
import os
import time
import base64
import urllib.parse
import urllib.request
import subprocess
import threading
import collections
from typing import Optional, Callable

# ---------------------------------------------------------------------------
# Audio Constants
# ---------------------------------------------------------------------------
# 44.1kHz, 16-bit (2 bytes), stereo (2 channels) = 176,400 bytes/second
PCM_BYTES_PER_SEC = 44100 * 2 * 2
CHUNK_MS = 100
CHUNK_BYTES = PCM_BYTES_PER_SEC * CHUNK_MS // 1000  # 17,640 bytes = 100ms
SILENCE_CHUNK = b"\x00" * CHUNK_BYTES
BUFFER_MAX_BYTES = PCM_BYTES_PER_SEC * 4           # 4 seconds max buffer


class PCMStreamPipeline:
    """
    Encapsulates the single persistent Icecast streaming connection and
    raw PCM audio buffering/pacing pipeline.
    """

    def __init__(
        self,
        server: str = "127.0.0.1",
        port: str = "8000",
        mount: str = "/stream",
        user: str = "source",
        password: str = "hackme",
        station_name: str = "Unlimited Python Radio",
        station_desc: str = "24/7 Streaming on the Hidden Cloud",
        bitrate: str = "128k"
    ):
        self.server = server
        self.port = str(port)
        self.mount = mount if mount.startswith('/') else f"/{mount}"
        self.user = user
        self.password = password
        self.station_name = station_name
        self.station_desc = station_desc
        self.bitrate = bitrate

        # Buffer synchronization
        self._pcm_buffer = collections.deque()
        self._pcm_total = 0
        self._buffer_lock = threading.Lock()
        self._buffer_has_space = threading.Condition(self._buffer_lock)
        self._buffer_has_data = threading.Condition(self._buffer_lock)

        self._master_lock = threading.Lock()
        self.master_process: Optional[subprocess.Popen] = None
        self.current_decoder: Optional[subprocess.Popen] = None

        self._stop_requested = False
        self._feeder_thread: Optional[threading.Thread] = None

    # -----------------------------------------------------------------------
    # Buffer Management (Thread-Safe)
    # -----------------------------------------------------------------------
    def buffer_push(self, data: bytes) -> int:
        """Pushes raw PCM bytes into the shared buffer. Drops oldest if full."""
        if not data:
            return 0
        offset = 0
        with self._buffer_has_space:
            while offset < len(data):
                while self._pcm_total >= BUFFER_MAX_BYTES:
                    try:
                        old = self._pcm_buffer.popleft()
                        self._pcm_total -= len(old)
                    except IndexError:
                        break
                space = BUFFER_MAX_BYTES - self._pcm_total
                if space <= 0:
                    break
                take = min(space, len(data) - offset)
                self._pcm_buffer.append(data[offset:offset + take])
                self._pcm_total += take
                offset += take
            self._buffer_has_data.notify_all()
        return offset

    def buffer_pop_exact(self, n: int) -> bytes:
        """Pops exactly n bytes from the buffer. If starving, pads with silence."""
        out = bytearray()
        with self._buffer_has_data:
            while len(out) < n:
                if not self._pcm_buffer:
                    break
                chunk = self._pcm_buffer[0]
                need = n - len(out)
                if len(chunk) <= need:
                    out += self._pcm_buffer.popleft()
                    self._pcm_total -= len(chunk)
                else:
                    out += chunk[:need]
                    self._pcm_buffer[0] = chunk[need:]
                    self._pcm_total -= need
            self._buffer_has_space.notify_all()
        if len(out) < n:
            out += b"\x00" * (n - len(out))
        return bytes(out)

    def buffer_clear(self):
        """Clears all buffered PCM (used on song skip or abrupt shutdown)."""
        with self._buffer_lock:
            self._pcm_buffer.clear()
            self._pcm_total = 0

    # -----------------------------------------------------------------------
    # Single Persistent Master Streamer
    # -----------------------------------------------------------------------
    def start_master_streamer(self) -> subprocess.Popen:
        """Starts the master ffmpeg encoder with single persistent connection to Icecast."""
        icecast_url = f"icecast://{self.user}:{self.password}@{self.server}:{self.port}{self.mount}"

        command = [
            "ffmpeg",
            "-hide_banner",
            "-loglevel", "error",
            "-f", "s16le",             # Raw PCM 16-bit little-endian
            "-ar", "44100",            # 44.1kHz
            "-ac", "2",                # Stereo
            "-i", "pipe:0",            # Read from stdin
            "-c:a", "libmp3lame",      # Encode to MP3
            "-b:a", self.bitrate,
            "-flush_packets", "1",
            "-content_type", "audio/mpeg",
            "-ice_name", self.station_name,
            "-ice_description", self.station_desc,
            "-f", "mp3",
            icecast_url
        ]

        print(f"[StreamPipeline] Connecting master encoder to Icecast at {self.server}:{self.port}{self.mount}...")
        log_file = open("radio_ffmpeg.log", "a", encoding="utf-8", errors="ignore")
        proc = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=log_file,
            bufsize=65536
        )
        # Prime connection with 300ms of silence
        try:
            proc.stdin.write(SILENCE_CHUNK * 3)
            proc.stdin.flush()
        except Exception:
            pass
        return proc

    def ensure_master_streamer(self) -> subprocess.Popen:
        """Ensures the master Icecast encoder is running and reconnects if disconnected."""
        if self._stop_requested:
            return self.master_process
        with self._master_lock:
            if self.master_process is None or self.master_process.poll() is not None:
                if self.master_process is not None:
                    try:
                        if self.master_process.stdin:
                            self.master_process.stdin.close()
                    except Exception:
                        pass
                    try:
                        self.master_process.terminate()
                        self.master_process.wait(timeout=2)
                    except Exception:
                        try:
                            self.master_process.kill()
                        except Exception:
                            pass
                print("[StreamPipeline] Master streamer starting...")
                self.master_process = self.start_master_streamer()
                time.sleep(0.5)
                if self.master_process.poll() is not None:
                    time.sleep(1.5)
                    self.master_process = self.start_master_streamer()
        return self.master_process

    # -----------------------------------------------------------------------
    # Continuous Master Feeder Loop
    # -----------------------------------------------------------------------
    def start(self):
        """Starts the persistent Icecast streamer and the master real-time feeder loop."""
        self.ensure_master_streamer()
        self._feeder_thread = threading.Thread(target=self._master_feeder_loop, name="MasterFeeder", daemon=True)
        self._feeder_thread.start()

    def _master_feeder_loop(self):
        """
        Continuously writes 100ms PCM chunks into master ffmpeg stdin at real-time pace.
        If buffer is starving (song transitions), it inserts silence chunks so the stream
        NEVER drops for listeners!
        """
        next_tick = time.monotonic()
        while not self._stop_requested:
            try:
                proc = self.ensure_master_streamer()
                chunk = self.buffer_pop_exact(CHUNK_BYTES)
                if proc and proc.poll() is None:
                    try:
                        proc.stdin.write(chunk)
                        proc.stdin.flush()
                    except (BrokenPipeError, OSError, ValueError):
                        pass
            except Exception as e:
                print(f"[StreamPipeline] Feeder error: {e}")

            next_tick += CHUNK_MS / 1000.0
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_tick = time.monotonic()

    # -----------------------------------------------------------------------
    # Track Playback & Decoder Pumping
    # -----------------------------------------------------------------------
    def play_track(self, filepath_or_url: str, title: str = "", is_stream: bool = False, watch_deletion: bool = True) -> float:
        """
        Decodes a track into raw PCM and pumps it into the continuous buffer.
        Returns duration in seconds.
        """
        if title:
            self.update_metadata(title)
        else:
            self.update_metadata(os.path.splitext(os.path.basename(filepath_or_url))[0])

        start_time = time.time()

        if is_stream:
            cmd = [
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-reconnect", "1",
                "-reconnect_streamed", "1",
                "-reconnect_delay_max", "5",
                "-reconnect_at_eof", "1",
                "-re",
                "-i", filepath_or_url,
                "-f", "s16le",
                "-ar", "44100",
                "-ac", "2",
                "pipe:1"
            ]
        else:
            # Copy to temp play path on Windows to avoid file locking
            ext = os.path.splitext(filepath_or_url)[1] or ".mp3"
            temp_play_path = filepath_or_url + f".playing{ext}"
            decode_target = filepath_or_url
            try:
                import shutil
                shutil.copyfile(filepath_or_url, temp_play_path)
                decode_target = temp_play_path
            except Exception:
                decode_target = filepath_or_url

            cmd = [
                "ffmpeg",
                "-hide_banner",
                "-loglevel", "error",
                "-re",
                "-i", decode_target,
                "-f", "s16le",
                "-ar", "44100",
                "-ac", "2",
                "pipe:1"
            ]

        log_file = open("radio_ffmpeg_decoder.log", "a", encoding="utf-8", errors="ignore")
        try:
            self.current_decoder = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=log_file,
                bufsize=65536
            )

            # Pump PCM from decoder stdout to buffer
            while not self._stop_requested:
                if watch_deletion and not is_stream and not os.path.exists(filepath_or_url):
                    print(f"[StreamPipeline] Song deleted ({os.path.basename(filepath_or_url)}), skipping...")
                    self.buffer_clear()
                    break

                chunk = self.current_decoder.stdout.read(16384)
                if not chunk:
                    break
                self.buffer_push(chunk)

        finally:
            if self.current_decoder:
                try:
                    if self.current_decoder.stdout:
                        self.current_decoder.stdout.close()
                except Exception:
                    pass
                if self.current_decoder.poll() is None:
                    try:
                        self.current_decoder.terminate()
                        self.current_decoder.wait(timeout=2)
                    except Exception:
                        try:
                            self.current_decoder.kill()
                        except Exception:
                            pass
                self.current_decoder = None

            if not is_stream and decode_target != filepath_or_url and os.path.exists(decode_target):
                try:
                    os.remove(decode_target)
                except OSError:
                    pass

        return time.time() - start_time

    # -----------------------------------------------------------------------
    # Metadata Updates (Async)
    # -----------------------------------------------------------------------
    def update_metadata(self, song_title: str):
        """Asynchronously sends Icecast metadata update."""
        def _send():
            try:
                encoded = urllib.parse.quote(song_title)
                url = f"http://{self.server}:{self.port}/admin/metadata?mount={self.mount}&mode=updinfo&song={encoded}"
                req = urllib.request.Request(url)
                auth = base64.b64encode(f"{self.user}:{self.password}".encode("utf-8")).decode("ascii")
                req.add_header("Authorization", f"Basic {auth}")
                urllib.request.urlopen(req, timeout=2)
                print(f"[Metadata] Updated title: {song_title}")
            except Exception:
                pass
        threading.Thread(target=_send, daemon=True).start()

    # -----------------------------------------------------------------------
    # Shutdown
    # -----------------------------------------------------------------------
    def shutdown(self):
        """Cleanly shuts down master encoder and decoders without socket errors."""
        self._stop_requested = True
        if self.current_decoder and self.current_decoder.poll() is None:
            try:
                self.current_decoder.terminate()
            except Exception:
                pass

        if self.master_process and self.master_process.poll() is None:
            try:
                if self.master_process.stdin:
                    self.master_process.stdin.close()
            except Exception:
                pass
            try:
                self.master_process.wait(timeout=2)
            except Exception:
                try:
                    self.master_process.terminate()
                except Exception:
                    pass
