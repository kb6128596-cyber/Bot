"""
radio.py - Radio Orchestrator with Single Streaming Pipeline & Smart Audio Cache

Refactored to separate the single persistent PCM streaming pipeline from the
request handler, downloader, AutoDJ playlist integration, and dedicated audio cache manager.
"""

import sys
import os
import time
import signal
import argparse
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import decoupled core components
from audio_cache import AudioCacheManager
from downloader import AudioDownloader
from autodj import AutoDJManager
from stream_pipeline import PCMStreamPipeline

# ---------------------------------------------------------------------------
# CLI & Environment Configuration
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="Unlimited Python Radio with Smart Audio Cache and Single Streaming Pipeline.")
parser.add_argument('--mount', type=str, default=os.getenv("ICECAST_MOUNT", "/stream"), help="Mountpoint for Icecast (e.g., /pop)")
parser.add_argument('--dir', type=str, default=os.getenv("MUSIC_DIR", "./music"), help="Directory containing audio files")
parser.add_argument('--server', type=str, default=os.getenv("ICECAST_SERVER", "localhost"), help="Icecast server IP")
parser.add_argument('--port', type=str, default=os.getenv("ICECAST_PORT", "8000"), help="Icecast server port")
parser.add_argument('--relay', type=str, default="", help="External Streaming URL to relay as AutoDJ")

# Cache & Duration Tunables
parser.add_argument('--cache-dir', type=str, default=os.getenv("CACHE_DIR", "./audio_cache"), help="Dedicated cache directory")
parser.add_argument('--max-cache-mb', type=int, default=int(os.getenv("MAX_CACHE_SIZE_MB", "500")), help="Max cache size in MB")
parser.add_argument('--retention-sec', type=int, default=int(os.getenv("CACHE_RETENTION_SECONDS", str(7 * 86400))), help="Cache retention in seconds")
parser.add_argument('--max-duration-sec', type=float, default=float(os.getenv("MAX_AUDIO_DURATION_SEC", "360.0")), help="Max song duration (360s limit)")
parser.add_argument('--max-concurrency', type=int, default=int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "2")), help="Max concurrent downloads")
parser.add_argument('--sync-interval', type=int, default=int(os.getenv("PLAYLIST_SYNC_INTERVAL_SEC", "15")), help="Playlist sync interval (seconds)")
parser.add_argument('--allow-trim', action='store_true', default=os.getenv("ALLOW_AUDIO_TRIM", "true").lower() in ("1", "true", "yes"), help="Trim songs exceeding 360s instead of rejecting")

args = parser.parse_args()

# Configuration
ICECAST_SERVER = args.server
ICECAST_PORT = args.port
ICECAST_USER = os.getenv("ICECAST_USER", "source")
ICECAST_PASSWORD = os.getenv("ICECAST_PASSWORD", "hackme")
ICECAST_MOUNT = args.mount
MUSIC_DIR = args.dir
RELAY_URL = args.relay

STATION_NAME = os.getenv("STATION_NAME", "Unlimited Python Radio")
STATION_DESC = os.getenv("STATION_DESC", "24/7 Streaming on the Hidden Cloud")
BITRATE = os.getenv("BITRATE", "128k")

# Global instances
pipeline: PCMStreamPipeline = None
cache_mgr: AudioCacheManager = None
downloader: AudioDownloader = None
autodj_mgr: AutoDJManager = None
stop_requested = False


def graceful_shutdown(signum, frame):
    """Graceful signal handler to stop all background workers cleanly."""
    global stop_requested, pipeline, cache_mgr, downloader, autodj_mgr
    if stop_requested:
        return
    print("\n[Radio] Initiating graceful shutdown...")
    stop_requested = True

    if autodj_mgr:
        autodj_mgr.shutdown()
    if downloader:
        downloader.shutdown()
    if cache_mgr:
        cache_mgr.shutdown()
    if pipeline:
        pipeline.shutdown()

    sys.exit(0)


signal.signal(signal.SIGINT, graceful_shutdown)
signal.signal(signal.SIGTERM, graceful_shutdown)


def main():
    global pipeline, cache_mgr, downloader, autodj_mgr, stop_requested

    # Station-specific cache directory to ensure complete isolation
    mount_slug = ICECAST_MOUNT.lstrip('/').replace('/', '_').replace('.', '_')
    station_cache_dir = os.path.join(args.cache_dir, mount_slug)

    print("================================================================")
    print(" Starting Unlimited Python Radio (Single Pipeline & Smart Cache)")
    print("================================================================")
    print(f"[Radio Config] Mount: {ICECAST_MOUNT} | Port: {ICECAST_PORT} | Station Dir: {MUSIC_DIR}")
    print(f"[Radio Config] Cache: {station_cache_dir} (Max: {args.max_cache_mb}MB, Limit: {args.max_duration_sec}s)")

    # 1. Initialize Dedicated Audio Cache Manager
    cache_mgr = AudioCacheManager(
        cache_dir=station_cache_dir,
        max_size_mb=args.max_cache_mb,
        retention_seconds=args.retention_sec
    )

    # 2. Initialize Request Handler & Audio Downloader
    downloader = AudioDownloader(
        cache_manager=cache_mgr,
        max_concurrent=args.max_concurrency,
        allow_trim=args.allow_trim
    )

    # 3. Initialize AutoDJ Manager with Playlist Monitoring
    autodj_mgr = AutoDJManager(
        music_dir=MUSIC_DIR,
        downloader=downloader,
        cache_manager=cache_mgr,
        sync_interval_sec=args.sync_interval,
        relay_url=RELAY_URL
    )

    # 4. Initialize Single Persistent PCM Stream Pipeline
    pipeline = PCMStreamPipeline(
        server=ICECAST_SERVER,
        port=ICECAST_PORT,
        mount=ICECAST_MOUNT,
        user=ICECAST_USER,
        password=ICECAST_PASSWORD,
        station_name=STATION_NAME,
        station_desc=STATION_DESC,
        bitrate=BITRATE
    )

    # Start the continuous master feeder loop (maintains persistent Icecast source connection 24/7)
    pipeline.start()

    # 5. Main Streaming Loop
    print("[Radio] Streaming pipeline running. Starting playback loop...")
    while not stop_requested:
        try:
            track_info = autodj_mgr.get_next_track(timeout_sec=8.0)

            if not track_info:
                # No track available yet, wait briefly while pipeline feeds silence to keep stream live
                for _ in range(10):
                    if stop_requested:
                        break
                    time.sleep(0.1)
                continue

            filepath_or_url, title, is_stream = track_info
            track_key = cache_mgr.generate_key(filepath_or_url)

            print(f"[Radio] Now Streaming: {title} ({os.path.basename(filepath_or_url)})")

            # Stream track through single PCM pipeline
            elapsed = pipeline.play_track(
                filepath_or_url,
                title=title,
                is_stream=is_stream,
                watch_deletion=True
            )

            # Release cache lock after playback finishes
            autodj_mgr.finish_track(track_key)

        except KeyboardInterrupt:
            graceful_shutdown(None, None)
        except Exception as e:
            print(f"[Radio Main Loop Error] {e}")
            time.sleep(1)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        graceful_shutdown(None, None)
