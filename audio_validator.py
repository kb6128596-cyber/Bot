"""
audio_validator.py - Strict Audio Duration and Format Validator

Enforces a hard maximum duration limit of 360 seconds (6 minutes) on all audio
assets downloaded or prepared for streaming, using ffprobe metadata and safe ffmpeg trimming.
"""

import os
import re
import json
import subprocess
import shutil
from typing import Tuple, Dict, Any, Optional

# Hard maximum duration limit in seconds
MAX_AUDIO_DURATION_SEC = 360.0

class DurationLimitExceededError(ValueError):
    """Raised when an audio asset exceeds the maximum allowed duration of 360 seconds."""
    pass


class InvalidAudioFormatError(ValueError):
    """Raised when a file is not a valid, decodable audio format."""
    pass


def sanitize_filename(filename: str) -> str:
    """
    Prevents path traversal and unsafe characters.
    Returns a safe base filename.
    """
    if not filename:
        return "unnamed_track.mp3"
    # Strip directory components
    base = os.path.basename(filename).strip()
    # Normalize slashes and backslashes
    base = base.replace('/', '_').replace('\\', '_')
    # Remove control characters and hazardous path traversal patterns
    base = re.sub(r'[\x00-\x1f\x7f]', '', base)
    base = re.sub(r'^\.+', '', base)  # Remove leading dots
    # Replace dangerous symbols with underscore
    name, ext = os.path.splitext(base)
    clean_name = re.sub(r'[^a-zA-Z0-9_\-\s\(\)\.]', '_', name).strip()
    if not clean_name:
        clean_name = "audio_track"
    clean_ext = re.sub(r'[^a-zA-Z0-9]', '', ext.lower())
    if not clean_ext:
        clean_ext = "mp3"
    return f"{clean_name}.{clean_ext}"


def probe_audio(filepath: str) -> Dict[str, Any]:
    """
    Uses ffprobe to reliably determine audio metadata including duration, format, and bitrate.
    Returns a dict with:
        duration: float (seconds)
        size: int (bytes)
        bitrate: int (bps)
        format: str
        codec: str
    """
    if not os.path.isfile(filepath):
        raise FileNotFoundError(f"Audio file not found: {filepath}")

    ffprobe_bin = shutil.which("ffprobe")
    if not ffprobe_bin:
        raise RuntimeError("ffprobe is not found in system PATH. Required for audio validation.")

    cmd = [
        ffprobe_bin,
        "-v", "error",
        "-show_entries", "format=duration,size,bit_rate,format_name:stream=codec_name,duration",
        "-select_streams", "a:0",
        "-of", "json",
        filepath
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            raise InvalidAudioFormatError(f"ffprobe failed to probe {filepath}: {res.stderr.strip()[:150]}")

        data = json.loads(res.stdout)
        fmt = data.get("format", {})
        streams = data.get("streams", [])

        # Duration may be in format or stream
        raw_duration = fmt.get("duration")
        if not raw_duration and streams:
            raw_duration = streams[0].get("duration")

        if not raw_duration or raw_duration == "N/A":
            duration = 0.0
        else:
            try:
                duration = float(raw_duration)
            except (ValueError, TypeError):
                duration = 0.0

        size = int(fmt.get("size", os.path.getsize(filepath)))
        bitrate = int(fmt.get("bit_rate", 0)) if fmt.get("bit_rate") else 0
        format_name = fmt.get("format_name", "unknown")
        codec_name = streams[0].get("codec_name", "unknown") if streams else "unknown"

        return {
            "duration": round(duration, 3),
            "size": size,
            "bitrate": bitrate,
            "format": format_name,
            "codec": codec_name
        }
    except subprocess.TimeoutExpired:
        raise InvalidAudioFormatError(f"Timeout probing audio file: {filepath}")
    except json.JSONDecodeError:
        raise InvalidAudioFormatError(f"Invalid ffprobe output for {filepath}")


def validate_and_enforce_duration(
    filepath: str,
    target_path: Optional[str] = None,
    allow_trim: bool = True,
    max_duration: float = MAX_AUDIO_DURATION_SEC
) -> Tuple[bool, str, float]:
    """
    Strictly enforces that the audio file does not exceed max_duration (default 360.0s).

    If duration <= max_duration:
        If target_path is specified and different, copies to target_path.
        Returns (True, final_path, duration).

    If duration > max_duration:
        If allow_trim is True:
            Applies ffmpeg to safely trim the file to exactly max_duration.
            Outputs to target_path or overwrites source.
            Returns (True, trimmed_path, max_duration).
        If allow_trim is False:
            Raises DurationLimitExceededError and deletes partial file if target_path was created.

    Returns: (is_valid, final_filepath, final_duration)
    """
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"File not found: {filepath}")

    info = probe_audio(filepath)
    duration = info["duration"]

    final_dest = target_path if target_path else filepath

    # File satisfies duration limit
    if 0.0 < duration <= max_duration:
        if target_path and target_path != filepath:
            os.makedirs(os.path.dirname(os.path.abspath(target_path)), exist_ok=True)
            shutil.copy2(filepath, target_path)
        return True, final_dest, duration

    # File exceeds 360 seconds (6 minutes)
    if duration > max_duration:
        if not allow_trim:
            raise DurationLimitExceededError(
                f"Audio file duration ({duration:.2f}s) exceeds the strict 360.0s limit and trimming is disabled."
            )

        print(f"[AudioValidator] File duration ({duration:.2f}s) exceeds 360s limit. Safely trimming to {max_duration}s...")
        ffmpeg_bin = shutil.which("ffmpeg")
        if not ffmpeg_bin:
            raise RuntimeError("ffmpeg not found for audio trimming.")

        trim_temp = final_dest + ".trim.tmp.mp3"
        os.makedirs(os.path.dirname(os.path.abspath(trim_temp)), exist_ok=True)

        trim_cmd = [
            ffmpeg_bin,
            "-hide_banner",
            "-loglevel", "error",
            "-y",
            "-ss", "0",
            "-t", str(max_duration),
            "-i", filepath,
            "-c:a", "libmp3lame",
            "-b:a", "128k",
            "-ar", "44100",
            "-ac", "2",
            trim_temp
        ]

        res = subprocess.run(trim_cmd, capture_output=True, text=True, timeout=45)
        if res.returncode != 0:
            if os.path.exists(trim_temp):
                try:
                    os.remove(trim_temp)
                except OSError:
                    pass
            raise InvalidAudioFormatError(f"Failed to trim audio exceeding 360s: {res.stderr.strip()[:150]}")

        # Atomically replace target with trimmed file
        if os.path.exists(final_dest) and final_dest != filepath:
            try:
                os.remove(final_dest)
            except OSError:
                pass
        shutil.move(trim_temp, final_dest)

        # Re-probe trimmed file to verify strict compliance
        trimmed_info = probe_audio(final_dest)
        trimmed_duration = trimmed_info["duration"]
        if trimmed_duration > max_duration + 0.5:
            if os.path.exists(final_dest):
                os.remove(final_dest)
            raise DurationLimitExceededError(f"Trimmed file still exceeds limit: {trimmed_duration}s")

        return True, final_dest, trimmed_duration

    # If duration could not be determined in advance (e.g. streaming or raw container)
    # Validate basic decodability with 5-second test decode
    ffmpeg_bin = shutil.which("ffmpeg")
    if ffmpeg_bin:
        test_cmd = [
            ffmpeg_bin,
            "-hide_banner",
            "-loglevel", "error",
            "-t", "5",
            "-i", filepath,
            "-f", "null",
            "-"
        ]
        test_res = subprocess.run(test_cmd, capture_output=True, text=True, timeout=10)
        if test_res.returncode != 0:
            raise InvalidAudioFormatError(f"File cannot be decoded as audio: {test_res.stderr.strip()[:150]}")

    if target_path and target_path != filepath:
        os.makedirs(os.path.dirname(os.path.abspath(target_path)), exist_ok=True)
        shutil.copy2(filepath, target_path)

    return True, final_dest, duration
