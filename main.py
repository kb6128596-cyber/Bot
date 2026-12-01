import os
import subprocess
import time
import sys
import json
import socket
import threading

# Auto-install dependencies if they are missing (useful for Pterodactyl/Linux containers)
try:
    import psutil
    from flask import Flask, render_template, request, redirect, url_for, flash, session
except ImportError:
    print("Installing missing modules...")
    subprocess.check_call([sys.executable, "-m", "pip", "install", "flask", "psutil", "python-dotenv"])
    import psutil
    from flask import Flask, render_template, request, redirect, url_for, flash, session

app = Flask(__name__)
app.secret_key = "super_secret_radio_key" # Needed for flash messages
app.config['TEMPLATES_AUTO_RELOAD'] = True

# Configuration constants & State Persistence
MOUNTS_FILE = "mounts.json"
RADIOS_FILE = "radios.json"               # legacy fallback for migration only
STATE_FILE = "streams_state.json"         # legacy fallback
ICECAST_INTERNAL_PORT = 8000
if os.path.exists('config.json'):
    try:
        with open('config.json', 'r') as f:
            _cfg = json.load(f)
            ICECAST_INTERNAL_PORT = _cfg.get('icecast_port', 8000)
    except Exception:
        pass

# Global state
active_streams = {}
streams_lock = threading.Lock()
icecast_lock = threading.Lock()
icecast_process = None
shutdown_event = threading.Event()

ALLOWED_AUDIO_EXTENSIONS = ('.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac')

def get_station_music_dir(mountpoint):
    """Returns a dedicated music directory path for a specific radio station."""
    import re
    clean_slug = re.sub(r'[^a-zA-Z0-9_\-]', '_', mountpoint.lstrip('/'))
    if not clean_slug:
        clean_slug = "station_default"
    station_dir = os.path.join(".", "music", "stations", clean_slug).replace('\\', '/')
    os.makedirs(station_dir, exist_ok=True)
    return station_dir

def get_station_songs(mountpoint):
    """Returns a list of uploaded song metadata dicts for a specific radio station."""
    station_dir = get_station_music_dir(mountpoint)
    songs = []
    if os.path.exists(station_dir):
        try:
            for fname in sorted(os.listdir(station_dir)):
                if fname.startswith('.'):
                    continue
                fpath = os.path.join(station_dir, fname)
                if os.path.isfile(fpath) and fname.lower().endswith(ALLOWED_AUDIO_EXTENSIONS):
                    size_bytes = os.path.getsize(fpath)
                    if size_bytes >= 1024 * 1024:
                        size_str = f"{size_bytes / (1024 * 1024):.2f} MB"
                    else:
                        size_str = f"{max(1, size_bytes // 1024)} KB"
                    mtime_str = time.strftime('%d-%m-%Y %H:%M', time.localtime(os.path.getmtime(fpath)))
                    songs.append({
                        'filename': fname,
                        'size_str': size_str,
                        'uploaded_at': mtime_str
                    })
        except Exception as e:
            print(f"[Station Songs Error] {e}")
    return songs

def save_streams_state():
    """Settings & Mount Data Save: Saves all radio stations to mounts.json so no data is lost on server restart."""
    with streams_lock:
        state = {}
        for mount, info in active_streams.items():
            is_playing = bool(info.get('is_playing', False))
            station_dir = get_station_music_dir(mount)
            station_name = info.get('name') or info.get('station_name') or mount.lstrip('/').replace('.mp3', '').replace('_', ' ').title()
            info['name'] = station_name
            info['station_name'] = station_name
            state[mount] = {
                'name': station_name,
                'station_name': station_name,
                'mount': mount,
                'username': info.get('username', 'source'),
                'password': info.get('password', ''),
                'music_dir': station_dir,
                'stream_url': info.get('stream_url', ''),
                'broadcast_url': info.get('broadcast_url', ''),
                'relay_url': info.get('relay_url', ''),
                'is_playing': is_playing,
                'status': 'playing' if is_playing else 'paused',
                'owner': info.get('owner', 'venom'),
                'created_at': info.get('created_at', time.strftime('%d-%m-%Y %H:%M:%S')),
                'bitrate': info.get('bitrate', '128 kbps'),
                'format': info.get('format', 'audio/mpeg')
            }
        try:
            # Primary store: mounts.json
            temp_file = f"{MOUNTS_FILE}.tmp"
            with open(temp_file, 'w', encoding='utf-8') as f:
                json.dump(state, f, indent=4)
            os.replace(temp_file, MOUNTS_FILE)
            # Also keep radios.json in sync for backward compatibility
            temp_file2 = f"{RADIOS_FILE}.tmp"
            with open(temp_file2, 'w', encoding='utf-8') as f:
                json.dump(state, f, indent=4)
            os.replace(temp_file2, RADIOS_FILE)
            print(f"[Mount Data Save] Successfully saved {len(state)} radio stations to {MOUNTS_FILE}")
        except Exception as e:
            print(f"[Mount Data Error] Failed to save {MOUNTS_FILE}: {e}")

def load_streams_state():
    """Loads all mount details from mounts.json (falls back to radios.json / streams_state.json for migration)."""
    target_file = MOUNTS_FILE if os.path.exists(MOUNTS_FILE) else (
        RADIOS_FILE if os.path.exists(RADIOS_FILE) else STATE_FILE)
    if not target_file or not os.path.exists(target_file):
        return
    with streams_lock:
        try:
            with open(target_file, 'r', encoding='utf-8') as f:
                state = json.load(f)
            streams_data = state.get('streams', state) if isinstance(state, dict) else {}
            
            server_ip = app.config.get('PUBLIC_IP', '127.0.0.1')
            icecast_port = app.config.get('ICECAST_PORT', 8000)

            for mount, info in streams_data.items():
                station_name = info.get('name') or info.get('station_name') or mount.lstrip('/').replace('.mp3', '').replace('_', ' ').title()
                username = info.get('username', 'source')
                password = info.get('password', '')
                music_dir = get_station_music_dir(mount)
                relay_url = info.get('relay_url', '')
                is_playing = bool(info.get('is_playing', False))
                owner = info.get('owner', 'venom')
                created_at = info.get('created_at', time.strftime('%d-%m-%Y %H:%M:%S'))
                bitrate = info.get('bitrate', '128 kbps')
                fmt = info.get('format', 'audio/mpeg')

                active_streams[mount] = {
                    'name': station_name,
                    'station_name': station_name,
                    'mount': mount,
                    'username': username,
                    'password': password,
                    'music_dir': music_dir,
                    'stream_url': f"http://{server_ip}:{icecast_port}{mount}",
                    'broadcast_url': f"icecast://{username}:{password}@{server_ip}:{icecast_port}{mount}",
                    'relay_url': relay_url,
                    'is_playing': is_playing,
                    'status': 'playing' if is_playing else 'paused',
                    'owner': owner,
                    'created_at': created_at,
                    'bitrate': bitrate,
                    'format': fmt,
                    'process': None,
                    'last_restart_time': 0
                }
            print(f"[Mount Data Load] Loaded {len(active_streams)} radio stations from {target_file}")
        except Exception as e:
            print(f"[Mount Data Error] Failed to load {target_file}: {e}")

autodj_lock = threading.RLock()

def cleanup_orphan_autodj(mountpoint, keep_pid=None):
    """Terminates any stray/orphan radio.py processes running for the same mountpoint and waits for exit."""
    target_arg = f"{mountpoint}_autodj"
    to_wait = []
    for p in psutil.process_iter(['pid', 'name', 'cmdline']):
        try:
            if keep_pid and p.info['pid'] == keep_pid:
                continue
            cmdline = p.info.get('cmdline') or []
            if any('radio.py' in part for part in cmdline) and target_arg in cmdline:
                for child in p.children(recursive=True):
                    try:
                        child.kill()
                        to_wait.append(child)
                    except Exception:
                        pass
                p.kill()
                to_wait.append(p)
        except (psutil.NoSuchProcess, psutil.AccessDenied, Exception):
            pass
    if to_wait:
        try:
            psutil.wait_procs(to_wait, timeout=2.0)
        except Exception:
            pass

def start_autodj(mountpoint):
    """Starts the AutoDJ process for a given radio mountpoint (thread-safe)."""
    with autodj_lock:
        if mountpoint not in active_streams:
            return False
        info = active_streams[mountpoint]
        
        # If already running, ensure no orphans and return True
        if info.get('process') is not None and info['process'].poll() is None:
            cleanup_orphan_autodj(mountpoint, keep_pid=info['process'].pid)
            return True

        # Ensure no duplicate/orphan radio.py process is lingering on this mountpoint
        cleanup_orphan_autodj(mountpoint)

        station_dir = get_station_music_dir(mountpoint)
        info['music_dir'] = station_dir
            
        env = os.environ.copy()
        env["ICECAST_USER"] = info.get('username', 'source')
        env["ICECAST_PASSWORD"] = info.get('password', 'hackme')
        
        cmd = [
            sys.executable, "radio.py", 
            "--mount", f"{mountpoint}_autodj", 
            "--dir", station_dir,
            "--server", "127.0.0.1",
            "--port", str(ICECAST_INTERNAL_PORT)
        ]
        if info.get('relay_url'):
            cmd.extend(["--relay", info['relay_url']])
            
        try:
            process = subprocess.Popen(cmd, env=env)
            info['process'] = process
            info['is_playing'] = True
            info['active_relay_url'] = info.get('relay_url', '')
            info['last_restart_time'] = time.time()
            print(f"[AutoDJ] Started AutoDJ for {mountpoint} (PID: {process.pid})")
            return True
        except Exception as e:
            print(f"[AutoDJ Error] Failed to start AutoDJ for {mountpoint}: {e}")
            return False

def stop_autodj(mountpoint, mark_paused=True):
    """Stops the AutoDJ process for a given radio mountpoint (thread-safe)."""
    with autodj_lock:
        if mountpoint not in active_streams:
            return
        info = active_streams[mountpoint]
        if mark_paused:
            info['is_playing'] = False
        info['last_restart_time'] = time.time()
        proc = info.get('process')
        if proc is not None and proc.poll() is None:
            try:
                parent = psutil.Process(proc.pid)
                children = parent.children(recursive=True)
                for child in children:
                    try:
                        child.kill()
                    except Exception:
                        pass
                parent.kill()
                try:
                    parent.wait(timeout=1.5)
                except Exception:
                    pass
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        cleanup_orphan_autodj(mountpoint)
        info['process'] = None
        print(f"[AutoDJ] Stopped AutoDJ for {mountpoint}")

def restore_playing_streams():
    """Restart Recovery: Restores radios that are saved in playing state after application restart."""
    restored = 0
    for mount, info in list(active_streams.items()):
        if info.get('is_playing'):
            print(f"[Restart Recovery] Restoring radio saved in playing state: {mount}...")
            if start_autodj(mount):
                restored += 1
            else:
                print(f"[Restart Recovery] Warning: Could not restore {mount}")
    print(f"[Restart Recovery] Finished recovery. {restored} radio station(s) restored.")

def autodj_watchdog_thread():
    """Radio Auto-Restart: If the AutoDJ process crashes, the watchdog will try to restart it."""
    print("[AutoDJ Watchdog] Radio Auto-Restart Watchdog started.")
    while not shutdown_event.is_set():
        try:
            for mount, info in list(active_streams.items()):
                if shutdown_event.is_set():
                    break
                with autodj_lock:
                    if info.get('is_playing'):
                        proc = info.get('process')
                        if proc is None or proc.poll() is not None:
                            exit_code = proc.poll() if proc else "None"
                            now = time.time()
                            # Avoid restarting in a tight loop (at least 3 seconds between restarts)
                            if now - info.get('last_restart_time', 0) >= 3:
                                print(f"[AutoDJ Watchdog] AutoDJ process for {mount} crashed/stopped (code: {exit_code}). Auto-restarting...")
                                info['last_restart_time'] = now
                                start_autodj(mount)
                        else:
                            cleanup_orphan_autodj(mount, keep_pid=proc.pid)
        except Exception as e:
            print(f"[AutoDJ Watchdog Error] {e}")
        time.sleep(2)

def start_icecast_server():
    global icecast_process
    with icecast_lock:
        if icecast_process is not None and icecast_process.poll() is None:
            return icecast_process
        print("[Icecast] Starting Icecast Server...")
        icecast_process = subprocess.Popen([sys.executable, "mini_icecast.py"])
        return icecast_process

def restart_icecast_server():
    global icecast_process
    with icecast_lock:
        print("[Icecast Watchdog] Restarting Icecast Server...")
        if icecast_process is not None and icecast_process.poll() is None:
            try:
                parent = psutil.Process(icecast_process.pid)
                for child in parent.children(recursive=True):
                    try:
                        child.terminate()
                    except Exception:
                        pass
                parent.terminate()
                parent.wait(timeout=2)
            except Exception:
                try:
                    icecast_process.kill()
                except Exception:
                    pass
        time.sleep(0.5)
        icecast_process = subprocess.Popen([sys.executable, "mini_icecast.py"])
        time.sleep(2)
        return icecast_process

def check_icecast_health(host='127.0.0.1', port=8000, timeout=2):
    """Internal radio listener: tests if Icecast server is responsive."""
    try:
        with socket.create_connection((host, port), timeout=timeout) as s:
            s.sendall(b"GET /health HTTP/1.0\r\nHost: localhost\r\nUser-Agent: Internal-Radio-Listener-Watchdog\r\n\r\n")
            data = s.recv(1024)
            return bool(data)
    except Exception:
        return False

def icecast_watchdog_thread():
    """Icecast Watchdog: Internal radio listener will try to restart the server if it goes down."""
    print("[Icecast Watchdog] Internal radio listener watchdog started.")
    time.sleep(3) # Wait for initial server startup
    while not shutdown_event.is_set():
        try:
            server_alive = (icecast_process is not None and icecast_process.poll() is None)
            responsive = False
            if server_alive:
                responsive = check_icecast_health('127.0.0.1', ICECAST_INTERNAL_PORT)
                
            if not server_alive or not responsive:
                if not shutdown_event.is_set():
                    reason = "process exited" if not server_alive else "internal radio listener probe failed"
                    print(f"[Icecast Watchdog] Internal radio listener detected Icecast server is down ({reason})! Restarting...")
                    restart_icecast_server()
                    print("[Icecast Watchdog] Icecast server restarted successfully.")
                    time.sleep(2)
        except Exception as e:
            print(f"[Icecast Watchdog Error] {e}")
        time.sleep(3)

# User Management, Slots & Quota
USERS_FILE = "users.json"
users_lock = threading.Lock()

def load_users():
    """Loads registered users from users.json."""
    if not os.path.exists(USERS_FILE):
        default_users = {
            "venom": {
                "username": "venom",
                "password": "bansal001",
                "role": "admin",
                "radio_slots": 999,
                "created_at": "10-10-2026 12:00:00",
                "last_login": "Never",
                "last_ip": "-"
            }
        }
        save_users(default_users)
        return default_users
    with users_lock:
        try:
            with open(USERS_FILE, 'r', encoding='utf-8') as f:
                users = json.load(f)
            # Ensure radio_slots is populated for all users
            for u_k, u_d in users.items():
                if 'radio_slots' not in u_d:
                    u_d['radio_slots'] = 999 if u_d.get('role') == 'admin' else 0
            return users
        except Exception as e:
            print(f"[Users Load Error] {e}")
            return {}

def save_users(users):
    """Saves registered users to users.json."""
    with users_lock:
        try:
            temp_file = f"{USERS_FILE}.tmp"
            with open(temp_file, 'w', encoding='utf-8') as f:
                json.dump(users, f, indent=4)
            os.replace(temp_file, USERS_FILE)
        except Exception as e:
            print(f"[Users Save Error] {e}")

def get_user_radios_count(username):
    """Returns number of live radio stations owned by a user."""
    return sum(1 for s in active_streams.values() if s.get('owner') == username)

def get_user_quota(username):
    """Returns tuple (radios_count, allowed_slots, available_slots) for a user."""
    users = load_users()
    u_data = users.get(username, {})
    if u_data.get('role') == 'admin' or username == 'venom':
        used = get_user_radios_count(username)
        return (used, 999, 999)
    max_slots = int(u_data.get('radio_slots', 0))
    used = get_user_radios_count(username)
    avail = max(0, max_slots - used)
    return (used, max_slots, avail)

_translation_cache = {}
_translation_lock = threading.Lock()

@app.route('/api/translate', methods=['POST'])
def api_translate():
    """Translates an array of UI strings into the requested target language with server-side caching."""
    import urllib.request
    import urllib.parse
    data = request.get_json(silent=True) or {}
    target_lang = (data.get('target') or 'en').strip()
    texts = data.get('texts') or []
    if not texts or target_lang == 'en':
        return {"translations": {t: t for t in texts}}

    result = {}
    missing = []
    with _translation_lock:
        lang_cache = _translation_cache.setdefault(target_lang, {})
        for t in texts:
            if not isinstance(t, str) or not t.strip():
                continue
            if t in lang_cache:
                result[t] = lang_cache[t]
            else:
                missing.append(t)

    if missing:
        # Translate in batches separated by newline
        batch_size = 25
        for i in range(0, len(missing), batch_size):
            batch = missing[i:i + batch_size]
            joined = "\n".join(s.replace("\n", " ") for s in batch)
            try:
                q = urllib.parse.quote(joined)
                url = f"https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl={urllib.parse.quote(target_lang)}&dt=t&q={q}"
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=6) as resp:
                    raw = json.loads(resp.read().decode('utf-8'))
                translated_full = "".join(part[0] for part in (raw[0] or []) if part and part[0])
                lines = [line.strip() for line in translated_full.split("\n")]
                with _translation_lock:
                    lang_cache = _translation_cache.setdefault(target_lang, {})
                    if len(lines) == len(batch):
                        for orig, trans in zip(batch, lines):
                            lang_cache[orig] = trans
                            result[orig] = trans
                    else:
                        # Fallback per-item if newline count differed
                        for orig in batch:
                            try:
                                q_single = urllib.parse.quote(orig)
                                u_single = f"https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl={urllib.parse.quote(target_lang)}&dt=t&q={q_single}"
                                r_single = urllib.request.Request(u_single, headers={"User-Agent": "Mozilla/5.0"})
                                with urllib.request.urlopen(r_single, timeout=4) as resp_s:
                                    raw_s = json.loads(resp_s.read().decode('utf-8'))
                                trans_s = "".join(part[0] for part in (raw_s[0] or []) if part and part[0]).strip()
                                lang_cache[orig] = trans_s or orig
                                result[orig] = trans_s or orig
                            except Exception:
                                result[orig] = orig
            except Exception as e:
                print(f"[Translate API Notice] {e}")
                for orig in batch:
                    result[orig] = orig

    return {"translations": result}

# ---------------------------------------------------------------------------
# Smart Audio Cache & Song Request APIs
# ---------------------------------------------------------------------------
@app.route('/api/request_song', methods=['POST'])
def api_request_song():
    """Accepts a song request URL or path, adds to queue, and triggers smart download/caching."""
    from audio_cache import AudioCacheManager
    from downloader import AudioDownloader
    from audio_validator import sanitize_filename

    data = request.get_json(silent=True) or request.form
    mountpoint = (data.get('mountpoint') or '').strip()
    source_url = (data.get('source_url') or data.get('song_url') or '').strip()
    title = (data.get('title') or '').strip()

    if not mountpoint or mountpoint not in active_streams:
        return {"success": False, "error": f"Invalid or inactive station: {mountpoint}"}, 404

    if not source_url:
        return {"success": False, "error": "Missing source_url or song_url parameter"}, 400

    mount_slug = mountpoint.lstrip('/').replace('/', '_').replace('.', '_')
    cache_dir = os.path.join(os.getenv("CACHE_DIR", "./audio_cache"), mount_slug)
    cache_mgr = AudioCacheManager(cache_dir=cache_dir)
    downloader = AudioDownloader(cache_manager=cache_mgr)

    # Submit request to downloader queue (validates strict 360s limit and caches)
    task = downloader.submit_request(source_url, title=title)

    return {
        "success": True,
        "message": "Song request added to processing queue.",
        "mountpoint": mountpoint,
        "source": source_url,
        "title": title or sanitize_filename(source_url)
    }

@app.route('/api/cache_stats', methods=['GET'])
def api_cache_stats():
    """Returns storage usage, file count, and limits for the audio cache."""
    from audio_cache import AudioCacheManager
    mountpoint = request.args.get('mount', '').strip()
    if mountpoint:
        mount_slug = mountpoint.lstrip('/').replace('/', '_').replace('.', '_')
        cache_dir = os.path.join(os.getenv("CACHE_DIR", "./audio_cache"), mount_slug)
    else:
        cache_dir = os.getenv("CACHE_DIR", "./audio_cache")

    cache_mgr = AudioCacheManager(cache_dir=cache_dir)
    stats = cache_mgr.get_stats()
    return {"success": True, "stats": stats}

@app.route('/api/queue', methods=['GET'])
def api_queue():
    """Returns queue status and playlist overview for a station."""
    mountpoint = request.args.get('mount', '').strip()
    if not mountpoint or mountpoint not in active_streams:
        return {"success": False, "error": "Station not found"}, 404

    info = active_streams[mountpoint]
    songs = get_station_songs(mountpoint)
    return {
        "success": True,
        "mountpoint": mountpoint,
        "is_playing": bool(info.get('is_playing')),
        "songs_count": len(songs),
        "songs": songs[:20],
        "relay_url": info.get('relay_url', '')
    }

@app.route('/')
def index():
    users = load_users()
    current_user = session.get('user')
    user_radios_count = 0
    user_slots = 0
    user_available_slots = 0
    if current_user:
        user_radios_count, user_slots, user_available_slots = get_user_quota(current_user)
        
    server_ip = request.host.split(':')[0] if request.host else app.config.get('PUBLIC_IP', '127.0.0.1')
    if app.config.get('PUBLIC_IP') and app.config.get('PUBLIC_IP') not in ['0.0.0.0', '127.0.0.1']:
        server_ip = app.config.get('PUBLIC_IP')
    icecast_port = app.config.get('ICECAST_PORT', 8001)
    if request.host and ':' in request.host:
        try:
            icecast_port = int(request.host.split(':')[1])
        except Exception:
            pass
            
    for m, s_info in active_streams.items():
        s_info['name'] = s_info.get('name') or s_info.get('station_name') or m.lstrip('/').replace('.mp3', '').replace('_', ' ').title()
        s_info['station_name'] = s_info['name']
        u = s_info.get('username', 'source')
        p = s_info.get('password', '')
        s_info['stream_url'] = f"http://{server_ip}:{icecast_port}{m}"
        s_info['broadcast_url'] = f"icecast://{u}:{p}@{server_ip}:{icecast_port}{m}"
        s_info['music_dir'] = get_station_music_dir(m)
        station_songs = get_station_songs(m)
        s_info['songs'] = station_songs
        s_info['songs_count'] = len(station_songs)
        
    # If a regular user is logged in, show only their own radio stations
    if current_user and not session.get('admin'):
        display_streams = {m: s for m, s in active_streams.items() if s.get('owner') == current_user}
    else:
        display_streams = active_streams
        
    return render_template(
        'index.html',
        streams=display_streams,
        users=users,
        user_radios_count=user_radios_count,
        user_slots=user_slots,
        user_available_slots=user_available_slots
    )

@app.route('/user/dashboard')
@app.route('/dashboard')
def user_dashboard():
    """Dedicated User Portal: Separate page for creating and managing only the user's own radio stations."""
    current_user = session.get('user')
    if not current_user:
        flash("Please log in to access your personal radio dashboard!", "warning")
        return redirect(url_for('login'))
        
    is_admin = session.get('admin', False)
    user_radios_count, user_slots, user_available_slots = get_user_quota(current_user)
    
    server_ip = request.host.split(':')[0] if request.host else app.config.get('PUBLIC_IP', '127.0.0.1')
    if app.config.get('PUBLIC_IP') and app.config.get('PUBLIC_IP') not in ['0.0.0.0', '127.0.0.1']:
        server_ip = app.config.get('PUBLIC_IP')
    icecast_port = app.config.get('ICECAST_PORT', 8001)
    if request.host and ':' in request.host:
        try:
            icecast_port = int(request.host.split(':')[1])
        except Exception:
            pass
            
    # Strictly filter: Current user sees ONLY their own radio stations
    my_streams = {}
    for m, s_info in active_streams.items():
        if s_info.get('owner') == current_user or is_admin:
            s_info['name'] = s_info.get('name') or s_info.get('station_name') or m.lstrip('/').replace('.mp3', '').replace('_', ' ').title()
            s_info['station_name'] = s_info['name']
            u = s_info.get('username', 'source')
            p = s_info.get('password', '')
            s_info['stream_url'] = f"http://{server_ip}:{icecast_port}{m}"
            s_info['broadcast_url'] = f"icecast://{u}:{p}@{server_ip}:{icecast_port}{m}"
            s_info['music_dir'] = get_station_music_dir(m)
            station_songs = get_station_songs(m)
            s_info['songs'] = station_songs
            s_info['songs_count'] = len(station_songs)
            my_streams[m] = s_info
            
    users = load_users()
    user_data = users.get(current_user, {})
    
    return render_template(
        'user_dashboard.html',
        streams=my_streams,
        user=current_user,
        user_data=user_data,
        user_radios_count=user_radios_count,
        user_slots=user_slots,
        user_available_slots=user_available_slots,
        is_admin=is_admin
    )

@app.route('/signup', methods=['GET', 'POST'])
def signup():
    if request.method == 'POST':
        email = request.form.get('email', '').strip()
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '').strip()
        confirm_password = request.form.get('confirm_password', '').strip()
        
        if not email or '@' not in email or '.' not in email.split('@')[-1]:
            flash("Please enter a valid email address (e.g. user@example.com)!", "danger")
            return render_template('signup.html')
        if len(username) < 3:
            flash("Username must be at least 3 characters long!", "danger")
            return render_template('signup.html')
        if len(password) < 4:
            flash("Password must be at least 4 characters long!", "danger")
            return render_template('signup.html')
        if password != confirm_password:
            flash("Passwords do not match!", "danger")
            return render_template('signup.html')
            
        users = load_users()
        if any(u.lower() == username.lower() for u in users):
            flash(f"Username '{username}' is already taken! Please choose another.", "danger")
            return render_template('signup.html')
        if any((u_d.get('email') or '').lower() == email.lower() for u_d in users.values() if u_d.get('email')):
            flash(f"Email '{email}' is already registered with another account!", "danger")
            return render_template('signup.html')
            
        from datetime import datetime
        now_str = datetime.now().strftime('%d-%m-%Y %H:%M:%S')
        client_ip = request.headers.get('X-Forwarded-For', request.remote_addr) or '127.0.0.1'
        
        # New signed up users start with 0 radio slots by default until admin allocates slots
        users[username] = {
            'username': username,
            'email': email,
            'password': password,
            'role': 'user',
            'radio_slots': 0,
            'created_at': now_str,
            'last_login': now_str,
            'last_ip': client_ip
        }
        save_users(users)
        
        session['user'] = username
        session['role'] = 'user'
        session.pop('admin', None)
        flash(f"🎉 Account created successfully! Welcome, {username} ({email})! Your radio slots quota is currently 0. Please ask the Admin to assign slots to create radios.", "success")
        return redirect(url_for('user_dashboard'))
        
    return render_template('signup.html')

@app.route('/login', methods=['GET', 'POST'])
def login():
    """User Login Portal: For general registered users (supports Username or Email)."""
    if request.method == 'POST':
        identifier = request.form.get('username', '').strip()
        password = request.form.get('password', '').strip()
        
        users = load_users()
        matched_user = None
        for u_key, u_data in users.items():
            u_email = (u_data.get('email') or '').strip()
            if (u_key.lower() == identifier.lower() or (u_email and u_email.lower() == identifier.lower())) and u_data.get('password') == password:
                matched_user = u_data
                break
                
        if matched_user:
            from datetime import datetime
            now_str = datetime.now().strftime('%d-%m-%Y %H:%M:%S')
            client_ip = request.headers.get('X-Forwarded-For', request.remote_addr) or '127.0.0.1'
            
            matched_user['last_login'] = now_str
            matched_user['last_ip'] = client_ip
            users[matched_user['username']] = matched_user
            save_users(users)
            
            session['user'] = matched_user['username']
            session['role'] = matched_user.get('role', 'user')
            if matched_user.get('role') == 'admin' or matched_user['username'] == 'venom':
                session['admin'] = True
                flash(f"👑 Welcome back, Administrator {matched_user['username']}!", "success")
                return redirect(url_for('index'))
            else:
                session.pop('admin', None)
                flash(f"Welcome back, {matched_user['username']}!", "success")
                return redirect(url_for('user_dashboard'))
        else:
            flash("Invalid username/email or password!", "danger")
            
    return render_template('login.html')

@app.route('/forgot-password', methods=['GET', 'POST'])
@app.route('/forgot_password', methods=['GET', 'POST'])
def forgot_password():
    """Forgot Password Portal: Allows users to reset their password by verifying Email & Username."""
    if request.method == 'POST':
        email = request.form.get('email', '').strip()
        username = request.form.get('username', '').strip()
        new_password = request.form.get('new_password', '').strip()
        confirm_password = request.form.get('confirm_password', '').strip()

        if not email or '@' not in email:
            flash("Please enter your registered email address!", "danger")
            return render_template('forgot_password.html')
        if not username:
            flash("Please enter your username!", "danger")
            return render_template('forgot_password.html')
        if len(new_password) < 4:
            flash("New password must be at least 4 characters long!", "danger")
            return render_template('forgot_password.html')
        if new_password != confirm_password:
            flash("New password and Confirm password do not match!", "danger")
            return render_template('forgot_password.html')

        users = load_users()
        matched_key = None
        matched_user = None
        for u_key, u_data in users.items():
            if u_key.lower() == username.lower():
                matched_key = u_key
                matched_user = u_data
                break

        if not matched_user:
            flash("Account not found! Please check your username and email.", "danger")
            return render_template('forgot_password.html')

        saved_email = (matched_user.get('email') or '').strip()
        if saved_email and saved_email.lower() != email.lower():
            flash("The email address entered does not match this username!", "danger")
            return render_template('forgot_password.html')

        # Update password (and bind email if account was created before email field existed)
        if not saved_email:
            matched_user['email'] = email
        matched_user['password'] = new_password
        users[matched_key] = matched_user
        save_users(users)

        flash(f"✅ Password reset successfully for '{matched_key}'! You can now log in with your new password.", "success")
        return redirect(url_for('login'))

    return render_template('forgot_password.html')

@app.route('/admin/login', methods=['GET', 'POST'])
def admin_login():
    """Admin Login Portal: Restricted exclusively to administrators."""
    if request.method == 'POST':
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '').strip()
        
        users = load_users()
        matched_user = None
        for u_key, u_data in users.items():
            if u_key.lower() == username.lower() and u_data.get('password') == password:
                matched_user = u_data
                break
                
        if matched_user:
            if matched_user.get('role') != 'admin' and matched_user['username'] != 'venom':
                flash("⛔ Access Denied: Standard user accounts cannot log in through the Admin Portal. Please use the User Login portal.", "danger")
                return render_template('admin_login.html')
                
            from datetime import datetime
            now_str = datetime.now().strftime('%d-%m-%Y %H:%M:%S')
            client_ip = request.headers.get('X-Forwarded-For', request.remote_addr) or '127.0.0.1'
            
            matched_user['last_login'] = now_str
            matched_user['last_ip'] = client_ip
            users[matched_user['username']] = matched_user
            save_users(users)
            
            session['user'] = matched_user['username']
            session['role'] = 'admin'
            session['admin'] = True
            flash(f"👑 Welcome to Admin Console, {matched_user['username']}!", "success")
            return redirect(url_for('admin_users'))
        else:
            flash("Invalid admin credentials!", "danger")
            
    return render_template('admin_login.html')

@app.route('/admin/users')
def admin_users():
    """Dedicated Admin Manage Users & Slot Allocation Page."""
    if not session.get('admin'):
        flash("Admin authentication required!", "danger")
        return redirect(url_for('admin_login'))
        
    server_ip = request.host.split(':')[0] if request.host else app.config.get('PUBLIC_IP', '127.0.0.1')
    if app.config.get('PUBLIC_IP') and app.config.get('PUBLIC_IP') not in ['0.0.0.0', '127.0.0.1']:
        server_ip = app.config.get('PUBLIC_IP')
    icecast_port = app.config.get('ICECAST_PORT', 8001)
    if request.host and ':' in request.host:
        try:
            icecast_port = int(request.host.split(':')[1])
        except Exception:
            pass
            
    for m, s_info in active_streams.items():
        s_info['name'] = s_info.get('name') or s_info.get('station_name') or m.lstrip('/').replace('.mp3', '').replace('_', ' ').title()
        s_info['stream_url'] = f"http://{server_ip}:{icecast_port}{m}"
        u = s_info.get('username', 'source')
        p = s_info.get('password', '')
        s_info['broadcast_url'] = f"icecast://{u}:{p}@{server_ip}:{icecast_port}{m}"
        station_songs = get_station_songs(m)
        s_info['songs'] = station_songs
        s_info['songs_count'] = len(station_songs)

    users = load_users()
    users_view_data = []
    total_slots = 0
    active_users = 0
    
    for u_name, u_data in users.items():
        user_stations = {m: s for m, s in active_streams.items() if s.get('owner') == u_name}
        radios_count = len(user_stations)
        slots = int(u_data.get('radio_slots', 0))
        if u_data.get('role') != 'admin' and u_name != 'venom':
            total_slots += slots
        avail = max(0, slots - radios_count)
        if u_data.get('last_login') != 'Never':
            active_users += 1
            
        users_view_data.append((u_name, {
            'username': u_data.get('username', u_name),
            'email': u_data.get('email', '-'),
            'role': u_data.get('role', 'user'),
            'radio_slots': slots,
            'radios_count': radios_count,
            'available_slots': avail,
            'stations': user_stations,
            'created_at': u_data.get('created_at', '-'),
            'last_login': u_data.get('last_login', 'Never'),
            'last_ip': u_data.get('last_ip', '-')
        }))

    stats = {
        'total_users': len(users),
        'total_radios': len(active_streams),
        'total_slots': total_slots,
        'active_users': active_users
    }
    return render_template('admin_users.html', users=users, users_view_data=users_view_data, stats=stats, streams=active_streams)

@app.route('/admin/update_slots', methods=['POST'])
def admin_update_slots():
    """Admin Endpoint: Updates assigned radio slot limits for a user."""
    if not session.get('admin'):
        flash("Admin access required!", "danger")
        return redirect(url_for('admin_login'))
        
    username = request.form.get('username', '').strip()
    slots_val = request.form.get('slots', '0').strip()
    
    try:
        slots_int = max(0, int(slots_val))
    except ValueError:
        flash("Invalid slot number format!", "danger")
        return redirect(url_for('admin_users'))
        
    users = load_users()
    if username in users:
        users[username]['radio_slots'] = slots_int
        save_users(users)
        flash(f"✅ Radio slots for '{username}' successfully updated to {slots_int}!", "success")
    else:
        flash(f"User '{username}' not found!", "warning")
        
    return redirect(url_for('admin_users'))

@app.route('/logout')
def logout():
    session.pop('admin', None)
    session.pop('user', None)
    session.pop('role', None)
    flash("Logged out successfully.", "success")
    return redirect(url_for('index'))

@app.route('/delete_user', methods=['POST'])
def delete_user():
    if not session.get('admin'):
        flash("Admin access required!", "danger")
        return redirect(url_for('admin_login'))
        
    username = request.form.get('username', '').strip()
    if username == 'venom':
        flash("Default admin account cannot be deleted!", "warning")
        return redirect(url_for('admin_users'))
        
    users = load_users()
    if username in users:
        # Also clean up all radio stations owned by this user
        owned_mounts = [m for m, s in active_streams.items() if s.get('owner') == username]
        for m in owned_mounts:
            stop_autodj(m, mark_paused=True)
            del active_streams[m]
        if owned_mounts:
            save_streams_state()
            
        del users[username]
        save_users(users)
        flash(f"User '{username}' and their {len(owned_mounts)} station(s) deleted successfully.", "success")
    else:
        flash(f"User '{username}' not found.", "warning")
        
    return redirect(url_for('admin_users'))

@app.route('/create', methods=['POST'])
def create_stream():
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        flash("Please log in to create and manage radio stations!", "warning")
        return redirect(url_for('login'))
        
    creator = current_user or 'venom'
    
    # Slot enforcement for non-admin users
    if not is_admin:
        used, allowed, avail = get_user_quota(creator)
        if used >= allowed:
            flash(f"❌ Slot Limit Reached! You have used {used} of {allowed} allowed radio slots. Please contact the Admin to assign more slots.", "danger")
            return redirect(request.referrer or url_for('user_dashboard'))
            
    import uuid
    import re
    import random
    import string
    
    station_name = request.form.get('station_name', '').strip()
    if not station_name:
        station_name = f"{creator.capitalize()}'s Radio"
        
    custom_mount = request.form.get('mountpoint', '').strip()
    if custom_mount:
        custom_mount = custom_mount.replace('\\', '/')
        if not custom_mount.startswith('/'):
            custom_mount = '/' + custom_mount
        body = custom_mount.lstrip('/')
        if body.endswith('.mp3'):
            body = body[:-4]
        cleaned_body = re.sub(r'[^a-zA-Z0-9_\-]', '_', body).strip('_')
        if not cleaned_body:
            cleaned_body = f"radio_{uuid.uuid4().hex[:6]}"
        mountpoint = f"/{cleaned_body}.mp3"
    else:
        # Generate slug mountpoint from station name
        slug = re.sub(r'[^a-zA-Z0-9_\-]', '_', station_name.lower()).strip('_')
        if not slug:
            slug = f"radio_{uuid.uuid4().hex[:6]}"
        mountpoint = f"/{slug}.mp3"
        
    # If mount already in active_streams, append unique suffix
    if mountpoint in active_streams:
        mountpoint = f"{mountpoint[:-4]}_{uuid.uuid4().hex[:4]}.mp3"

    music_dir = get_station_music_dir(mountpoint)
    
    password = ''.join(random.choices(string.ascii_letters + string.digits, k=12))
    username = "source"

    server_ip = app.config.get('PUBLIC_IP', request.host.split(':')[0])
    icecast_port = app.config.get('ICECAST_PORT', 8000)
    stream_url = f"http://{server_ip}:{icecast_port}{mountpoint}"
    broadcast_url = f"icecast://{username}:{password}@{server_ip}:{icecast_port}{mountpoint}"

    from datetime import datetime
    created_at_str = datetime.now().strftime('%d-%m-%Y %H:%M:%S')

    active_streams[mountpoint] = {
        'name': station_name,
        'station_name': station_name,
        'mount': mountpoint,
        'username': username,
        'password': password,
        'music_dir': music_dir,
        'stream_url': stream_url,
        'broadcast_url': broadcast_url,
        'relay_url': '',
        'is_playing': False,
        'status': 'paused',
        'owner': creator,
        'created_at': created_at_str,
        'bitrate': '128 kbps',
        'format': 'audio/mpeg',
        'process': None,
        'last_restart_time': 0
    }
    save_streams_state()
    
    if is_admin:
        flash(f"✅ Radio '{station_name}' Created Successfully! Mount: {mountpoint}", "success")
        return redirect(request.referrer or url_for('index'))
    else:
        new_used = get_user_radios_count(creator)
        flash(f"✅ Radio '{station_name}' Created Successfully! Mount: {mountpoint} (Slots used: {new_used}/{allowed})", "success")
        return redirect(request.referrer or url_for('user_dashboard'))

@app.route('/upload_music', methods=['POST'])
def upload_music():
    """Uploads one or more audio files to a specific radio station's playlist and connects them to its Listener URL."""
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        flash("Please log in to upload songs to your radio station!", "warning")
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint', '').strip()
    if mountpoint not in active_streams:
        flash(f"Station '{mountpoint}' not found!", "danger")
        return redirect(url_for('index'))
        
    info = active_streams[mountpoint]
    if not is_admin and info.get('owner') != current_user:
        flash("Permission Denied: You can only upload songs to your own radio station!", "danger")
        return redirect(url_for('index'))
        
    files = request.files.getlist('music_files')
    if not files or all(not f.filename for f in files):
        flash("Please select at least one audio file (.mp3, .wav, .m4a, .ogg, .aac, .flac) to upload!", "warning")
        return redirect(url_for('index'))
        
    import re
    station_dir = get_station_music_dir(mountpoint)
    uploaded_count = 0
    skipped_files = []
    
    for f in files:
        if not f or not f.filename:
            continue
        raw_name = os.path.basename(f.filename)
        name_part, ext_part = os.path.splitext(raw_name)
        ext_lower = ext_part.lower()
        if ext_lower not in ALLOWED_AUDIO_EXTENSIONS:
            skipped_files.append(raw_name)
            continue
        clean_name = re.sub(r'[^a-zA-Z0-9_\-\s\(\)\.]', '_', name_part).strip()
        if not clean_name:
            clean_name = f"track_{int(time.time())}"
        final_filename = f"{clean_name}{ext_lower}"
        save_path = os.path.join(station_dir, final_filename)
        f.save(save_path)
        uploaded_count += 1
        
    if uploaded_count > 0:
        with autodj_lock:
            info['music_dir'] = station_dir
            was_relay = bool(info.get('active_relay_url') or info.get('relay_url'))
            info['relay_url'] = ''
            info['is_playing'] = True
            info['status'] = 'playing'
            proc = info.get('process')
            if was_relay or proc is None or proc.poll() is not None:
                stop_autodj(mountpoint, mark_paused=False)
                start_autodj(mountpoint)
            else:
                cleanup_orphan_autodj(mountpoint, keep_pid=proc.pid)
        save_streams_state()
        total_songs = len(get_station_songs(mountpoint))
        flash(
            f"✅ Uploaded {uploaded_count} song(s) to {mountpoint} (Total uploaded: {total_songs})! "
            f"Connected & streaming live on Listener URL: {info.get('stream_url')}",
            "success"
        )
    else:
        flash("No valid audio files uploaded. Supported formats: MP3, WAV, M4A, OGG, AAC, FLAC.", "danger")
        
    if skipped_files:
        flash(f"Skipped unsupported file(s): {', '.join(skipped_files)}", "warning")
        
    return redirect(request.referrer or (url_for('index') if session.get('admin') else url_for('user_dashboard')))

@app.route('/delete_music', methods=['POST'])
def delete_music():
    """Deletes a specific uploaded song from a radio station's playlist."""
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        flash("Please log in to manage station songs!", "warning")
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint', '').strip()
    filename = os.path.basename(request.form.get('filename', '').strip())
    
    if mountpoint not in active_streams:
        flash(f"Station '{mountpoint}' not found!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    info = active_streams[mountpoint]
    if not is_admin and info.get('owner') != current_user:
        flash("Permission Denied: You can only delete songs from your own radio station!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    station_dir = get_station_music_dir(mountpoint)
    target_path = os.path.join(station_dir, filename)
    
    if filename and os.path.isfile(target_path):
        try:
            try:
                os.remove(target_path)
            except PermissionError:
                with autodj_lock:
                    was_playing = bool(info.get('is_playing'))
                    stop_autodj(mountpoint, mark_paused=False)
                    os.remove(target_path)
                    if was_playing:
                        start_autodj(mountpoint)
            remaining = len(get_station_songs(mountpoint))
            save_streams_state()
            flash(f"🗑️ Deleted '{filename}' from {mountpoint} ({remaining} song(s) remaining).", "success")
        except Exception as e:
            flash(f"Failed to delete '{filename}': {e}", "danger")
    else:
        flash(f"Song '{filename}' not found in {mountpoint}.", "warning")
        
    return redirect(request.referrer or (url_for('index') if session.get('admin') else url_for('user_dashboard')))

@app.route('/save_relay', methods=['POST'])
def save_relay():
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint')
    relay_url = (request.form.get('relay_url') or '').strip()
    
    if mountpoint in active_streams:
        info = active_streams[mountpoint]
        if not is_admin and info.get('owner') != current_user:
            flash("Permission Denied: You can only configure your own radio station!", "danger")
            return redirect(url_for('index'))
            
        info['relay_url'] = relay_url
        if info.get('is_playing') and info.get('process') is not None and info['process'].poll() is None:
            stop_autodj(mountpoint, mark_paused=False)
            start_autodj(mountpoint)
            flash("URL Saved! Stream restarted with new relay link.", "success")
        else:
            flash(f"AutoDJ Relay URL saved for {mountpoint}. Press Play to stream.", "success")
        save_streams_state()
            
    return redirect(request.referrer or (url_for('index') if session.get('admin') else url_for('user_dashboard')))

@app.route('/update_station', methods=['POST'])
def update_station():
    """Allows station owner or admin to change mount name and broadcast password."""
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        flash("Please log in to manage radio settings!", "warning")
        return redirect(url_for('login'))
        
    current_mount = request.form.get('current_mount', '').strip()
    new_mount_raw = request.form.get('new_mount', '').strip()
    new_password = request.form.get('new_password', '').strip()
    
    if current_mount not in active_streams:
        flash(f"Station '{current_mount}' not found!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    info = active_streams[current_mount]
    if not is_admin and info.get('owner') != current_user:
        flash("Permission Denied: You can only edit your own radio stations!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    if len(new_password) < 4:
        flash("Radio password must be at least 4 characters long!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    if not new_mount_raw:
        flash("Mount name cannot be empty!", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    # Format and sanitize new_mount
    new_mount = new_mount_raw.replace('\\', '/')
    if not new_mount.startswith('/'):
        new_mount = '/' + new_mount
        
    import re
    import shutil
    body = new_mount.lstrip('/')
    if body.endswith('.mp3'):
        body = body[:-4]
    cleaned_body = re.sub(r'[^a-zA-Z0-9_\-]', '_', body).strip('_')
    if not cleaned_body:
        cleaned_body = "station"
    new_mount = f"/{cleaned_body}.mp3"
    
    # Check if new_mount is already in use by another station
    if new_mount != current_mount and new_mount in active_streams:
        flash(f"❌ Mount name '{new_mount}' is already taken by another station! Please choose a different name.", "danger")
        return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
        
    was_playing = bool(info.get('is_playing', False))
    
    # If it was playing, stop process cleanly before renaming
    if was_playing:
        stop_autodj(current_mount, mark_paused=False)

    # Migrate station's uploaded songs directory if mount name changed
    if new_mount != current_mount:
        old_dir = get_station_music_dir(current_mount)
        new_dir = get_station_music_dir(new_mount)
        if os.path.exists(old_dir) and old_dir != new_dir:
            for item in os.listdir(old_dir):
                src_item = os.path.join(old_dir, item)
                dst_item = os.path.join(new_dir, item)
                if os.path.isfile(src_item):
                    shutil.move(src_item, dst_item)
            try:
                os.rmdir(old_dir)
            except Exception:
                pass
        info['music_dir'] = new_dir
        
    server_ip = request.host.split(':')[0] if request.host else app.config.get('PUBLIC_IP', '127.0.0.1')
    if app.config.get('PUBLIC_IP') and app.config.get('PUBLIC_IP') not in ['0.0.0.0', '127.0.0.1']:
        server_ip = app.config.get('PUBLIC_IP')
    icecast_port = app.config.get('ICECAST_PORT', 8001)
    if request.host and ':' in request.host:
        try:
            icecast_port = int(request.host.split(':')[1])
        except Exception:
            pass
            
    username = info.get('username', 'source')
    
    new_station_name = request.form.get('station_name', '').strip()
    if new_station_name:
        info['name'] = new_station_name
        info['station_name'] = new_station_name
        
    info['mount'] = new_mount
    info['password'] = new_password
    info['stream_url'] = f"http://{server_ip}:{icecast_port}{new_mount}"
    info['broadcast_url'] = f"icecast://{username}:{new_password}@{server_ip}:{icecast_port}{new_mount}"
    
    if new_mount != current_mount:
        del active_streams[current_mount]
        active_streams[new_mount] = info
        
    save_streams_state()
    
    if was_playing:
        start_autodj(new_mount)
        flash(f"✅ Radio updated! Listener URL: {info['stream_url']} | Icecast Broadcast URL: {info['broadcast_url']} (Stream auto-reconnected)", "success")
    else:
        flash(f"✅ Radio updated! Listener URL: {info['stream_url']} | Icecast Broadcast URL: {info['broadcast_url']}", "success")
        
    return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))

@app.route('/play', methods=['POST'])
def play_stream():
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint')
    if mountpoint in active_streams:
        info = active_streams[mountpoint]
        if not is_admin and info.get('owner') != current_user:
            flash("Permission Denied: You can only control your own radio station!", "danger")
            return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
            
        if info.get('process') is None or info['process'].poll() is not None:
            info['is_playing'] = True
            started = start_autodj(mountpoint)
            save_streams_state()
            if started:
                if info.get('relay_url'):
                    flash(f"Started relaying external stream on {mountpoint}", "success")
                else:
                    flash(f"Started background music on {mountpoint}", "success")
            else:
                flash(f"Failed to start stream on {mountpoint}", "danger")
        else:
            flash(f"Stream {mountpoint} is already playing!", "warning")
            
    return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))

@app.route('/pause', methods=['POST'])
def pause_stream():
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint')
    if mountpoint in active_streams:
        info = active_streams[mountpoint]
        if not is_admin and info.get('owner') != current_user:
            flash("Permission Denied: You can only control your own radio station!", "danger")
            return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
            
        stop_autodj(mountpoint, mark_paused=True)
        save_streams_state()
        flash(f"Paused streaming on {mountpoint}", "warning")
        
    return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))

@app.route('/delete', methods=['POST'])
def delete_stream():
    current_user = session.get('user')
    is_admin = session.get('admin')
    
    if not current_user and not is_admin:
        return redirect(url_for('login'))
        
    mountpoint = request.form.get('mountpoint')
    if mountpoint in active_streams:
        info = active_streams[mountpoint]
        if not is_admin and info.get('owner') != current_user:
            flash("Permission Denied: You can only delete your own radio station!", "danger")
            return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))
            
        import shutil
        stop_autodj(mountpoint, mark_paused=True)
        station_dir = get_station_music_dir(mountpoint)
        if os.path.exists(station_dir):
            shutil.rmtree(station_dir, ignore_errors=True)
        del active_streams[mountpoint]
        save_streams_state()
        flash(f"Deleted radio {mountpoint}. Slot has been freed up!", "success")
        
    return redirect(request.referrer or (url_for('index') if is_admin else url_for('user_dashboard')))

@app.route('/<path:stream_path>')
def stream_audio_proxy(stream_path):
    """Fallback proxy: serves audio stream directly from Flask if accessed on web port."""
    mount = f"/{stream_path}"
    if mount in active_streams or mount.endswith(('.mp3', '.ogg', '.aac')):
        import urllib.request
        from flask import Response
        try:
            def generate_stream():
                req = urllib.request.Request(f"http://127.0.0.1:{ICECAST_INTERNAL_PORT}{mount}")
                with urllib.request.urlopen(req, timeout=15) as stream_conn:
                    while True:
                        chunk = stream_conn.read(4096)
                        if not chunk:
                            break
                        yield chunk
            return Response(generate_stream(), mimetype="audio/mpeg", headers={
                "Cache-Control": "no-cache, no-store",
                "Pragma": "no-cache",
                "Accept-Ranges": "none",
                "Access-Control-Allow-Origin": "*"
            })
        except Exception as e:
            return f"Stream unavailable: {e}", 502
    return "Not Found", 404

def main():
    print("=======================================")
    print(" Starting Hidden Cloud Radio Server...")
    print("=======================================")
    
    # 1. Start the mini_icecast server in the background
    start_icecast_server()
    
    # Give the server a moment to start
    time.sleep(2)
    
    # 2. Configuration loading
    host = '0.0.0.0'
    port = 5000
    if os.path.exists('config.json'):
        try:
            with open('config.json', 'r') as f:
                config = json.load(f)
                host = config.get('host', host)
                port = config.get('port', port)
        except Exception as e:
            print(f"Error loading config.json: {e}")

    app.config['PUBLIC_IP'] = host if host else '127.0.0.1'
    app.config['ICECAST_PORT'] = port  # Both share the same public port now
    
    # 3. Settings Save & Restart Recovery
    # Load previously saved radio stations and restore playing ones
    load_streams_state()
    restore_playing_streams()

    # 4. Start Watchdog threads
    # Radio Auto-Restart Watchdog (monitors AutoDJ processes)
    threading.Thread(target=autodj_watchdog_thread, daemon=True).start()
    # Icecast Watchdog (internal radio listener monitors Icecast server)
    threading.Thread(target=icecast_watchdog_thread, daemon=True).start()

    # 5. Start Flask Dashboard
    print("[2] Starting Web Dashboard (Flask)...")
    threading.Thread(target=lambda: app.run(host='127.0.0.1', port=5000, debug=False, use_reloader=False, threaded=True), daemon=True).start()

    def handle_proxy_client(client_socket, client_addr=None):
        try:
            client_socket.settimeout(10.0)
            first_chunk = client_socket.recv(8192)
            if not first_chunk:
                client_socket.close()
                return
            client_socket.settimeout(None)
                
            request_str = first_chunk.decode('utf-8', errors='ignore')
            first_line = request_str.split('\r\n')[0]
            
            parts = first_line.split(' ')
            path = parts[1].split('?')[0] if len(parts) >= 2 else ''
            
            is_icecast = False
            if any(first_line.startswith(m) for m in ['SOURCE', 'ICECAST', 'PUT']):
                is_icecast = True
            elif path in active_streams or f"{path}_autodj" in active_streams:
                is_icecast = True
            elif any(path.endswith(ext) for ext in ['.mp3', '.ogg', '.aac', '.m3u', '.pls', '.flac']):
                is_icecast = True
            elif any(path.startswith(prefix) for prefix in ['/radio_', '/stream', '/autodj', '/health', '/ping']):
                is_icecast = True
                
            target_port = ICECAST_INTERNAL_PORT if is_icecast else 5000
            
            # Inject X-Forwarded-For for Icecast GET requests so listener deduplication knows client IP
            if is_icecast and first_line.startswith('GET ') and client_addr and b"\r\n\r\n" in first_chunk:
                if b"x-forwarded-for:" not in first_chunk.lower():
                    hdr, body = first_chunk.split(b"\r\n\r\n", 1)
                    xff = f"\r\nX-Forwarded-For: {client_addr[0]}\r\n\r\n".encode('utf-8')
                    first_chunk = hdr + xff + body
            
            target_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            target_socket.connect(('127.0.0.1', target_port))
            target_socket.sendall(first_chunk)
            
            def forward(src, dst):
                try:
                    while True:
                        data = src.recv(65536)
                        if not data:
                            break
                        dst.sendall(data)
                except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
                    pass
                finally:
                    for s in (src, dst):
                        try:
                            s.shutdown(socket.SHUT_RDWR)
                        except Exception:
                            pass
                        try:
                            s.close()
                        except Exception:
                            pass
                    
            threading.Thread(target=forward, args=(client_socket, target_socket), daemon=True).start()
            threading.Thread(target=forward, args=(target_socket, client_socket), daemon=True).start()
        except Exception:
            try:
                client_socket.close()
            except Exception:
                pass

    try:
        # Start Multiplexer on the configured public port
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(('0.0.0.0', port if isinstance(port, int) else int(port or 5000)))
        server.listen(100)
        print(f"===========================================================")
        print(f" SERVER RUNNING ON SINGLE PORT: {port}")
        print(f" Multiplexer is routing traffic for Web & Radio seamlessly!")
        print(f" Public IP: {app.config['PUBLIC_IP']}")
        print(f"===========================================================")
        
        while True:
            conn, addr = server.accept()
            threading.Thread(target=handle_proxy_client, args=(conn, addr), daemon=True).start()
            
    except OSError as e:
        print(f"Cannot bind to port {port} - {e}")
    except KeyboardInterrupt:
        print("\nShutting down everything...")
    finally:
        shutdown_event.set()
        # Stop all running stream processes (preserve is_playing so state survives)
        for mountpoint in list(active_streams.keys()):
            stop_autodj(mountpoint, mark_paused=False)
            
        # Stop Icecast server
        if icecast_process is not None and icecast_process.poll() is None:
            try:
                parent = psutil.Process(icecast_process.pid)
                for child in parent.children(recursive=True):
                    try:
                        child.terminate()
                    except Exception:
                        pass
                parent.terminate()
            except Exception:
                pass
                
        # Save final state so persistent settings and playing state remain intact
        save_streams_state()
        print("[Shutdown] Completed clean shutdown.")

if __name__ == "__main__":
    main()
