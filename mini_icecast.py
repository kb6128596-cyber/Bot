import socket
import threading
import sys
import os
import json
import time
import base64

# Redirect stdout and stderr to a log file (line-buffered for real-time logs)
log_file = open("mini_icecast.log", "a", encoding="utf-8", buffering=1)
sys.stdout = log_file
sys.stderr = log_file

HOST = '0.0.0.0'
PORT = 8000

# ---- Tunable parameters (overridable via config.json) ----
SOURCE_USER = "source"
SOURCE_PASSWORD = "hackme"
MAX_LISTENERS_PER_MOUNT = 200
MAX_CONNS_PER_IP = 60           # max new listener connections per IP in the window
IP_WINDOW_SEC = 10              # sliding window for per-IP rate limiting
SOURCE_COOLDOWN_SEC = 1.5       # min gap between source disconnect & reconnect on a mount
BURST_BUFFER_MAX = 65536

if os.path.exists('config.json'):
    try:
        with open('config.json', 'r', encoding='utf-8') as f:
            config = json.load(f)
            PORT = config.get('icecast_port', PORT)
            SOURCE_USER = config.get('icecast_source_user', SOURCE_USER)
            SOURCE_PASSWORD = config.get('icecast_source_password', SOURCE_PASSWORD)
            MAX_LISTENERS_PER_MOUNT = int(config.get('max_listeners_per_mount', MAX_LISTENERS_PER_MOUNT))
            MAX_CONNS_PER_IP = int(config.get('max_conns_per_ip', MAX_CONNS_PER_IP))
            IP_WINDOW_SEC = int(config.get('ip_window_sec', IP_WINDOW_SEC))
            SOURCE_COOLDOWN_SEC = float(config.get('source_cooldown_sec', SOURCE_COOLDOWN_SEC))
            BURST_BUFFER_MAX = int(config.get('burst_buffer_max', BURST_BUFFER_MAX))
    except Exception:
        pass

# Lock to synchronize access to shared dictionaries
state_lock = threading.Lock()

# Dictionary to hold listeners for each mountpoint
mountpoints = {}

# Track listener identity per mountpoint to prevent duplicate connections from the same client
listener_clients = {}

# Track active source socket per mountpoint so duplicate sources don't collide
source_sockets = {}

# Buffer for each mountpoint to store recent audio data (burst buffer)
burst_buffers = {}

active_sources = set()

# Timestamp of the last source disconnect per mount (for reconnect cooldown)
source_last_disconnect = {}

# Per-IP sliding window of recent listener connection timestamps
listener_conn_times = {}

# Cached source credentials (mount -> (user, pass)) + file mtime for reload
_source_creds = {"__global__": (SOURCE_USER, SOURCE_PASSWORD)}
_source_creds_mtime = 0.0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def safe_close_socket(sock):
    """Cleanly shuts down and closes a socket without raising WinError 10054/10038."""
    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def send_http(conn, status_line, extra_headers=b"", body=b""):
    """Send a minimal HTTP response and close the connection."""
    try:
        resp = status_line + b"\r\n" + extra_headers + b"Content-Length: " + str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n" + body
        conn.sendall(resp)
    except Exception:
        pass
    safe_close_socket(conn)


def parse_headers(request_text):
    """Parses HTTP headers into a lowercase-key dictionary."""
    headers_dict = {}
    for line in request_text.split('\r\n')[1:]:
        if ':' in line:
            k, v = line.split(':', 1)
            headers_dict[k.strip().lower()] = v.strip()
    return headers_dict


def parse_basic_auth(headers_map):
    """Extracts (user, password) from an Authorization: Basic header."""
    auth = headers_map.get('authorization', '')
    if not auth.lower().startswith('basic '):
        return None, None
    try:
        decoded = base64.b64decode(auth[6:]).decode('utf-8', errors='ignore')
        if ':' in decoded:
            user, pw = decoded.split(':', 1)
            return user, pw
    except Exception:
        pass
    return None, None


def load_source_credentials():
    """
    Loads per-mount source credentials from mounts.json (cached, reloaded on change).
    Falls back to radios.json for backward compatibility.
    Returns a dict: {mount: (user, password)}. The '__global__' key holds the fallback.
    The '_autodj' suffixed mounts share credentials with their base mount.
    """
    global _source_creds, _source_creds_mtime
    creds = {"__global__": (SOURCE_USER, SOURCE_PASSWORD)}
    data_file = None
    if os.path.exists('mounts.json'):
        data_file = 'mounts.json'
    elif os.path.exists('radios.json'):
        data_file = 'radios.json'
    else:
        return creds
    try:
        mtime = os.path.getmtime(data_file)
        if mtime != _source_creds_mtime:
            with open(data_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
            for mount, info in data.items():
                user = info.get('username', SOURCE_USER)
                pw = info.get('password', '')
                creds[mount] = (user, pw)
            _source_creds = creds
            _source_creds_mtime = mtime
            return creds
    except Exception:
        pass
    return _source_creds


def authenticate_source(mount, headers_map):
    """
    Validates source credentials. Checks per-mount (mounts.json), falling back
    to the global source credential. Returns True if authorised.
    """
    creds = load_source_credentials()
    user, pw = parse_basic_auth(headers_map)
    if user is None:
        return False

    # Normalise mount: strip '_autodj' suffix to find the base credential.
    base_mount = mount[:-7] if mount.endswith('_autodj') else mount
    expected = creds.get(base_mount) or creds.get(mount) or creds.get("__global__")
    exp_user, exp_pw = expected
    return (user == exp_user) and (pw == exp_pw)


def remove_listener(mount, conn):
    """Thread-safely removes a listener socket from a mountpoint and closes it."""
    with state_lock:
        if mount in mountpoints and conn in mountpoints[mount]:
            mountpoints[mount].remove(conn)
        if mount in listener_clients:
            keys_to_remove = [k for k, v in listener_clients[mount].items() if v is conn]
            for k in keys_to_remove:
                del listener_clients[mount][k]
    safe_close_socket(conn)


def check_listener_rate_limit(client_ip):
    """
    Sliding-window rate limit per IP. Returns True if the connection is allowed.
    Also trims old timestamps from the window.
    """
    now = time.time()
    with state_lock:
        times = listener_conn_times.get(client_ip, [])
        times = [t for t in times if now - t < IP_WINDOW_SEC]
        if len(times) >= MAX_CONNS_PER_IP:
            listener_conn_times[client_ip] = times
            return False
        times.append(now)
        listener_conn_times[client_ip] = times
        return True


def get_listener_count(mount):
    with state_lock:
        return len(mountpoints.get(mount, []))


# ---------------------------------------------------------------------------
# Connection handler
# ---------------------------------------------------------------------------

def handle_connection(conn, addr):
    global mountpoints, burst_buffers, active_sources
    try:
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass

    try:
        conn.settimeout(10.0)
        header_data = b""
        while b"\r\n\r\n" not in header_data:
            try:
                chunk = conn.recv(1024)
            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, socket.timeout, OSError):
                safe_close_socket(conn)
                return
            if not chunk:
                safe_close_socket(conn)
                return
            header_data += chunk
            if len(header_data) > 16384:
                safe_close_socket(conn)
                return

        # Split headers and the initial audio body
        headers_raw, initial_body = header_data.split(b"\r\n\r\n", 1)
        request = headers_raw.decode('utf-8', errors='ignore')
        lines = request.split('\r\n')
        if not lines:
            safe_close_socket(conn)
            return

        first_line = lines[0]
        parts = first_line.split(' ')
        if len(parts) < 2:
            safe_close_socket(conn)
            return

        method = parts[0].upper()
        raw_path = parts[1]
        mount = raw_path.split('?')[0]
        headers_map = parse_headers(request)

        # ------------------------------------------------------------------
        # SOURCE / PUT / ICECAST  ->  radio broadcaster
        # ------------------------------------------------------------------
        if method in ['SOURCE', 'PUT', 'ICECAST']:
            # 1) Authenticate the source
            if not authenticate_source(mount, headers_map):
                print(f"[SERVER] Source auth FAILED on {mount} from {addr[0]}")
                send_http(conn,
                          b"HTTP/1.0 401 Unauthorized",
                          b"WWW-Authenticate: Basic realm=\"Icecast\"\r\n",
                          b"Unauthorized")
                return

            # 2) Reconnect cooldown: only for external live sources when there is no currently-active source
            with state_lock:
                old_source = source_sockets.get(mount)
                now = time.time()
                if old_source is None and not mount.endswith('_autodj'):
                    last_disc = source_last_disconnect.get(mount, 0)
                    if now - last_disc < SOURCE_COOLDOWN_SEC:
                        wait = SOURCE_COOLDOWN_SEC - (now - last_disc)
                        print(f"[SERVER] Source reconnect on {mount} too soon ({wait:.2f}s left in cooldown). Rejecting.")
                        send_http(conn,
                                  b"HTTP/1.0 503 Service Unavailable",
                                  b"Retry-After: " + str(int(wait) + 1).encode() + b"\r\n",
                                  b"Reconnect cooldown active")
                        return
                # Takeover: close any lingering old source on the same mount
                if old_source is not None and old_source is not conn:
                    safe_close_socket(old_source)
                source_sockets[mount] = conn
                active_sources.add(mount)
                if mount not in mountpoints:
                    mountpoints[mount] = []
                burst_buffers[mount] = initial_body if initial_body else b""

            print(f"[SERVER] Source connected on mountpoint: {mount} ...")

            # Respond properly to source handshake
            try:
                if headers_map.get('expect', '').lower() == '100-continue':
                    conn.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
                else:
                    conn.sendall(
                        b"HTTP/1.0 200 OK\r\n"
                        b"Server: Icecast 2.4.4\r\n"
                        b"Connection: Keep-Alive\r\n\r\n"
                    )
            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
                with state_lock:
                    if source_sockets.get(mount) is conn:
                        source_sockets.pop(mount, None)
                        active_sources.discard(mount)
                        source_last_disconnect[mount] = time.time()
                safe_close_socket(conn)
                return

            # Source read timeout: 30s allows normal streaming while cleaning up dead sources
            conn.settimeout(30.0)

            try:
                while True:
                    try:
                        chunk = conn.recv(8192)
                    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, socket.timeout, OSError):
                        break

                    if not chunk:
                        break

                    with state_lock:
                        target_mounts = [mount]
                        if mount.endswith('_autodj'):
                            live_mount = mount[:-7]
                            if live_mount not in active_sources:
                                target_mounts.append(live_mount)

                        listeners_by_mount = {}
                        for t_mount in target_mounts:
                            if t_mount not in burst_buffers:
                                burst_buffers[t_mount] = b""
                            burst_buffers[t_mount] += chunk
                            if len(burst_buffers[t_mount]) > BURST_BUFFER_MAX:
                                burst_buffers[t_mount] = burst_buffers[t_mount][-BURST_BUFFER_MAX:]

                            if t_mount in mountpoints and mountpoints[t_mount]:
                                listeners_by_mount[t_mount] = list(mountpoints[t_mount])

                    # Broadcast audio chunk to active listeners outside the lock
                    for t_mount, listeners in listeners_by_mount.items():
                        dead_listeners = []
                        for listener in listeners:
                            try:
                                listener.sendall(chunk)
                            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, socket.timeout, OSError):
                                dead_listeners.append(listener)

                        for dead in dead_listeners:
                            remove_listener(t_mount, dead)
            finally:
                with state_lock:
                    if source_sockets.get(mount) is conn:
                        source_sockets.pop(mount, None)
                        active_sources.discard(mount)
                        source_last_disconnect[mount] = time.time()
                safe_close_socket(conn)
                print(f"[SERVER] Source disconnected from {mount}.")

        # ------------------------------------------------------------------
        # OPTIONS / HEAD
        # ------------------------------------------------------------------
        elif method in ['OPTIONS', 'HEAD']:
            try:
                conn.sendall(
                    b"HTTP/1.0 200 OK\r\n"
                    b"Content-Type: audio/mpeg\r\n"
                    b"Access-Control-Allow-Origin: *\r\n"
                    b"Access-Control-Allow-Methods: GET, OPTIONS, HEAD\r\n"
                    b"Access-Control-Allow-Headers: *\r\n"
                    b"Connection: close\r\n\r\n"
                )
            except Exception:
                pass
            safe_close_socket(conn)
            return

        # ------------------------------------------------------------------
        # GET  ->  listener or health check
        # ------------------------------------------------------------------
        elif method == 'GET':
            if any(p in mount for p in ['/admin/metadata', '/health', '/ping', '/status', '/favicon.ico']):
                try:
                    conn.sendall(
                        b"HTTP/1.0 200 OK\r\n"
                        b"Content-Type: text/plain\r\n"
                        b"Access-Control-Allow-Origin: *\r\n"
                        b"Connection: close\r\n\r\nOK"
                    )
                except Exception:
                    pass
                safe_close_socket(conn)
                return

            forwarded_ip = headers_map.get('x-forwarded-for', '').split(',')[0].strip()
            client_ip = forwarded_ip if forwarded_ip else addr[0]
            user_agent = headers_map.get('user-agent', 'unknown')
            client_key = f"{client_ip}|{user_agent}"

            # 1) Per-IP rate limit
            if not check_listener_rate_limit(client_ip):
                print(f"[SERVER] Listener rate-limit exceeded for {client_ip} on {mount}")
                send_http(conn, b"HTTP/1.0 429 Too Many Requests",
                          b"Retry-After: " + str(IP_WINDOW_SEC).encode() + b"\r\n",
                          b"Too many connections")
                return

            # 2) Per-mount listener cap
            if get_listener_count(mount) >= MAX_LISTENERS_PER_MOUNT:
                print(f"[SERVER] Listener cap reached ({MAX_LISTENERS_PER_MOUNT}) on {mount}")
                send_http(conn, b"HTTP/1.0 503 Service Unavailable",
                          b"Retry-After: 5\r\n",
                          b"Listener limit reached")
                return

            # Send HTTP response headers
            try:
                conn.settimeout(3.0)
                conn.sendall(
                    b"HTTP/1.0 200 OK\r\n"
                    b"Content-Type: audio/mpeg\r\n"
                    b"Accept-Ranges: none\r\n"
                    b"Connection: close\r\n"
                    b"Cache-Control: no-cache, no-store\r\n"
                    b"Pragma: no-cache\r\n"
                    b"Access-Control-Allow-Origin: *\r\n\r\n"
                )

                with state_lock:
                    initial_burst = burst_buffers.get(mount, b"")
                if initial_burst:
                    conn.sendall(initial_burst)
            except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, socket.timeout, OSError):
                safe_close_socket(conn)
                return

            # Register listener connection on this mountpoint (dead sockets are cleaned up automatically by recv loop below)
            with state_lock:
                if mount not in mountpoints:
                    mountpoints[mount] = []
                if mount not in listener_clients:
                    listener_clients[mount] = {}

                listener_clients[mount][client_key] = conn
                if conn not in mountpoints[mount]:
                    mountpoints[mount].append(conn)
                total_listeners = len(mountpoints[mount])

            print(f"[SERVER] Listener connected ({client_ip}) on {mount} | Active listeners: {total_listeners}")

            # Actively monitor listener socket for disconnect (FIN / RST)
            try:
                while True:
                    with state_lock:
                        still_registered = (mount in mountpoints and conn in mountpoints[mount])
                    if not still_registered:
                        break
                    try:
                        data = conn.recv(1024)
                        if not data:
                            break
                    except socket.timeout:
                        continue
                    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
                        break
            finally:
                remove_listener(mount, conn)
        else:
            safe_close_socket(conn)

    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
        safe_close_socket(conn)
    except Exception as e:
        print(f"[SERVER] Connection handler notice: {e}")
        safe_close_socket(conn)


# ---------------------------------------------------------------------------
# Periodic cleanup of stale state
# ---------------------------------------------------------------------------

def cleanup_thread():
    """Periodically trims stale per-IP rate-limit entries and empty listener maps."""
    while True:
        try:
            now = time.time()
            with state_lock:
                # Trim IPs whose whole window has expired
                stale_ips = [ip for ip, times in listener_conn_times.items()
                             if all(now - t >= IP_WINDOW_SEC for t in times)]
                for ip in stale_ips:
                    listener_conn_times.pop(ip, None)

                # Drop empty listener_clients mounts
                empty_mounts = [m for m, c in listener_clients.items() if not c]
                for m in empty_mounts:
                    listener_clients.pop(m, None)

                # Drop empty mountpoints entries
                empty_mp = [m for m, lst in mountpoints.items() if not lst]
                for m in empty_mp:
                    mountpoints.pop(m, None)
        except Exception as e:
            print(f"[SERVER] Cleanup thread error: {e}")
        time.sleep(30)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        s.bind((HOST, PORT))
    except OSError:
        print(f"[ERROR] Port {PORT} is already in use. Is another server running?")
        return

    s.listen(64)
    print("=====================================================")
    print(" Mini Icecast Server is LIVE!")
    print(f" Port: {PORT} | Max listeners/mount: {MAX_LISTENERS_PER_MOUNT}")
    print(f" Per-IP rate limit: {MAX_CONNS_PER_IP} conns / {IP_WINDOW_SEC}s")
    print(f" Source reconnect cooldown: {SOURCE_COOLDOWN_SEC}s | Source auth: enabled")
    print("=====================================================")

    # Start the stale-state cleanup thread
    threading.Thread(target=cleanup_thread, daemon=True).start()

    while True:
        try:
            conn, addr = s.accept()
            threading.Thread(target=handle_connection, args=(conn, addr), daemon=True).start()
        except Exception:
            time.sleep(0.1)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down.")
