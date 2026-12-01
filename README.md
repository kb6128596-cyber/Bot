# Unlimited Python Radio & Smart Audio Server

An enterprise-grade 24/7 Python Radio server featuring a **Single Persistent PCM Audio Streaming Pipeline**, **Smart Audio Cache Manager**, **Bounded Request Downloader**, and **Strict Six-Minute Duration Enforcement**.

---

## 🏗️ Architecture Overview

The server separates responsibilities cleanly across independent, decoupled components:

```
┌────────────────────────────────────────────────────────────────────────┐
│                        User & Web Requests                             │
│       (Flask Dashboard / API / AutoDJ Rotation / Uploads)              │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│               Request Handler & Audio Downloader (downloader.py)       │
│  - Bounded concurrency queue (MAX_CONCURRENT_DOWNLOADS)                │
│  - Request deduplication (In-flight & cache-hit detection)             │
│  - Atomic .tmp file writes with timeout & retry handling               │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│              Strict Audio Validator (audio_validator.py)               │
│  - FFprobe format and duration inspection                              │
│  - HARD LIMIT: 360 seconds (6 minutes) maximum duration                │
│  - Safe trimming to 360s via FFmpeg (or strict rejection)              │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│               Dedicated Audio Cache Manager (audio_cache.py)           │
│  - Metadata registry (cache_metadata.json)                             │
│  - Active Playback Locks: Files currently playing are NEVER deleted    │
│  - Automatic LRU eviction when cache exceeds MAX_CACHE_SIZE_MB         │
│  - Background retention expiry cleanup (CACHE_RETENTION_SECONDS)       │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│                 AutoDJ Playlist Manager (autodj.py)                    │
│  - Priority Queue: User song requests played before AutoDJ rotation    │
│  - Periodic playlist directory sync (PLAYLIST_SYNC_INTERVAL_SEC)       │
│  - Sliding-window pre-caching respecting cache budget                  │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│            Single Persistent PCM Pipeline (stream_pipeline.py)         │
│  - Single persistent ffmpeg encoder connection to Icecast (pipe:0)     │
│  - Real-time 44.1kHz 16-bit stereo PCM chunk feeder (176.4 KB/s)       │
│  - Automatic silence padding during track transitions                  │
│  - Zero listener stream drops during song changes                      │
└────────────────────────────────────────────────────────────────────────┘
```

---

## ⚡ Key Capabilities

1. **Single Persistent Icecast Connection:**
   - Instead of restarting the encoder on every song, a single master encoder process maintains a continuous connection to the Icecast mountpoint.
   - Paces audio in 100ms PCM chunks with silence fallback on stalls, providing seamless gapless playback.

2. **Dedicated Audio Cache Manager:**
   - Stores prepared audio files in `CACHE_DIR`.
   - Tracks metadata, file size, duration, and last access timestamp.
   - Automatically evicts least recently used (LRU) files when storage exceeds `MAX_CACHE_SIZE_MB`.
   - **Active File Protection:** Files currently streaming or actively downloading are locked and cannot be evicted.
   - Inactive files older than `CACHE_RETENTION_SECONDS` are purged automatically.

3. **Strict 360-Second (6-Minute) Audio Limit:**
   - Every audio asset is verified via `ffprobe`.
   - Files with known or validated duration exceeding 360.0s are safely trimmed to 360s (or rejected if trimming is disabled).
   - Prevents infinite or runaway files from exhausting disk space or memory.

4. **AutoDJ & Request Queue:**
   - High-priority user requests (`/api/request_song`) are queued and played first.
   - Scans station music directory periodically for newly added or deleted songs.
   - Smart sliding-window pre-caching ensures large music libraries do not overflow cache limits.

---

## ⚙️ Configuration (.env & config.json)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ICECAST_SERVER` | `127.0.0.1` | Icecast server IP address or hostname |
| `ICECAST_PORT` | `8000` | Icecast server port |
| `ICECAST_USER` | `source` | Icecast source username |
| `ICECAST_PASSWORD` | `hackme` | Icecast source password |
| `ICECAST_MOUNT` | `/stream` | Icecast mount point (e.g. `/stream`) |
| `CACHE_DIR` | `./audio_cache` | Dedicated directory for cached audio files |
| `MAX_CACHE_SIZE_MB` | `500` | Maximum cache capacity in Megabytes |
| `CACHE_RETENTION_SECONDS` | `604800` | Retention period before inactive files expire (7 days) |
| `MAX_AUDIO_DURATION_SEC` | `360.0` | Hard duration limit in seconds (6 minutes) |
| `ALLOW_AUDIO_TRIM` | `true` | Safely trim audio >360s to 360s instead of dropping |
| `MAX_CONCURRENT_DOWNLOADS` | `2` | Bounded concurrent download workers |
| `DOWNLOAD_TIMEOUT_SEC` | `30` | Network timeout for audio downloads |
| `DOWNLOAD_RETRIES` | `2` | Retry attempts on download failures |
| `PLAYLIST_SYNC_INTERVAL_SEC` | `15` | Frequency of AutoDJ playlist folder scans |
| `CACHE_CLEANUP_INTERVAL_SEC` | `60` | Frequency of background cache cleanup checks |

---

## 🚀 Running the Radio

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```
*Ensure `ffmpeg` and `ffprobe` are installed on your system PATH.*

### 2. Start Web Server & Radio
```bash
python main.py
```
*Accessible at `http://127.0.0.1:8001/` (Web Dashboard & Player).*

### 3. CLI Direct Execution
```bash
python radio.py --mount /pop --dir ./music/stations/pop --server 127.0.0.1 --port 8000
```

---

## 📡 API Endpoints

- **Request a Song:**
  ```http
  POST /api/request_song
  Content-Type: application/json

  {
    "mountpoint": "/stream.mp3",
    "source_url": "https://example.com/audio/track.mp3",
    "title": "My Favorite Song"
  }
  ```

- **Inspect Cache Statistics:**
  ```http
  GET /api/cache_stats?mount=/stream.mp3
  ```

- **Inspect Queue & Playlist:**
  ```http
  GET /api/queue?mount=/stream.mp3
  ```

---

## 🛠️ Troubleshooting

- **Audio file skipped (> 360s):** If a file exceeds 360 seconds and `ALLOW_AUDIO_TRIM=false`, it is rejected. Enable `ALLOW_AUDIO_TRIM=true` in `.env` to auto-trim to 6 minutes.
- **Cache full:** The LRU eviction worker automatically evicts oldest unplayed files to stay under `MAX_CACHE_SIZE_MB`. If needed, increase `MAX_CACHE_SIZE_MB`.
- **Stream drops:** The single PCM pipeline provides silence chunks during transition gaps so listeners never experience a disconnect. Verify your Icecast server port and credentials.
