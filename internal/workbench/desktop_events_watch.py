# Guest-side watcher for Claude Desktop freedesktop notifications.
# Watches /run/desktop-session/notifications.json (default Desktop) and
# /run/desktop-<24hex>/notifications.json (per-account Desktops).
import ctypes
import json
import os
from pathlib import Path
import re
import select
import struct
import sys
import time

IN_MOVED_TO, IN_CREATE, IN_Q_OVERFLOW, IN_IGNORED, IN_ONLYDIR = 0x80, 0x100, 0x4000, 0x8000, 0x1000000
DESKTOP_DIR_RE = re.compile(r"^desktop-([0-9a-f]{24})$")


def desktop_id_for_dirname(name):
    if name == "desktop-session":
        return "default"
    match = DESKTOP_DIR_RE.fullmatch(name)
    return match.group(1) if match else ""


def read_json(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def emit(payload):
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


class Inotify:
    """Directory change wakeups through libc; callers fall back to polling."""

    def __init__(self):
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.fd = self.libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify unavailable")
        self.watches = {}

    def add(self, path, mask):
        if path in self.watches.values():
            return True
        wd = self.libc.inotify_add_watch(self.fd, os.fsencode(str(path)), mask | IN_ONLYDIR)
        if wd >= 0:
            self.watches[wd] = path
        return wd >= 0

    def wait(self, timeout, relevant):
        if not select.select([self.fd], [], [], timeout)[0]:
            return False
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return False
        found, offset = False, 0
        while offset + 16 <= len(data):
            wd, mask, _, size = struct.unpack_from("iIII", data, offset)
            name = data[offset + 16:offset + 16 + size].rstrip(b"\0").decode("utf-8", "ignore")
            offset += 16 + size
            if mask & IN_IGNORED:
                self.watches.pop(wd, None)
            found = found or bool(mask & IN_Q_OVERFLOW) or relevant(self.watches.get(wd), name)
        return found


def watch(request):
    root = Path(request.get("root") or "/run")
    heartbeat = max(1.0, float(request.get("heartbeat", 15.0)))
    max_age = max(1.0, float(request.get("max_age", 60.0)))
    fast, slow = 0.2, 1.5
    file_stats, last_seq = {}, {}
    try:
        notifier = Inotify() if request.get("inotify", True) else None
    except (OSError, AttributeError, TypeError):
        notifier = None

    def discover_dirs():
        found = []
        try:
            entries = list(root.iterdir())
        except OSError:
            return found
        for entry in entries:
            desktop_id = desktop_id_for_dirname(entry.name)
            if not desktop_id:
                continue
            try:
                if entry.is_dir() and not entry.is_symlink():
                    found.append((desktop_id, entry))
            except OSError:
                continue
        return found

    def ensure_watches():
        if notifier is None or not root.is_dir():
            return False
        notifier.add(root, IN_CREATE | IN_MOVED_TO)
        for _, directory in discover_dirs():
            notifier.add(directory, IN_MOVED_TO | IN_CREATE)
        return True

    def relevant(directory, name):
        if directory is None:
            return False
        if directory == root:
            return bool(desktop_id_for_dirname(name))
        return name == "notifications.json"

    def scan():
        changed = False
        active_ids = set()
        for desktop_id, directory in discover_dirs():
            active_ids.add(desktop_id)
            path = directory / "notifications.json"
            try:
                st = path.stat()
            except OSError:
                continue
            sig = (st.st_ino, st.st_size, st.st_mtime_ns)
            if file_stats.get(desktop_id) == sig:
                continue
            file_stats[desktop_id] = sig
            changed = True
            state = read_json(path)
            items = state.get("items") if isinstance(state.get("items"), list) else []
            now = time.time()
            # If the Desktop restarted with a fresh store, its sequence starts
            # over from 1; reset our cursor when the file's top seq drops.
            top_seq = state.get("seq")
            if isinstance(top_seq, int) and top_seq < last_seq.get(desktop_id, 0):
                last_seq[desktop_id] = 0
            prev_seq = last_seq.get(desktop_id, 0)
            for item in items:
                if not isinstance(item, dict):
                    continue
                seq = item.get("seq")
                if not isinstance(seq, int) or seq <= prev_seq:
                    continue
                last_seq[desktop_id] = max(last_seq.get(desktop_id, 0), seq)
                created = item.get("created_at")
                if not isinstance(created, (int, float)) or now - created > max_age:
                    continue
                summary = item.get("summary") if isinstance(item.get("summary"), str) else ""
                body = item.get("body") if isinstance(item.get("body"), str) else ""
                if not summary and not body:
                    continue
                emit({
                    "id": f"desktop:{desktop_id}:{seq}:{int(created * 1000)}",
                    "event": "desktop_notification",
                    "desktop_id": desktop_id,
                    "seq": seq,
                    "app_name": item.get("app_name") if isinstance(item.get("app_name"), str) else "",
                    "title": summary,
                    "body": body,
                    "urgency": item.get("urgency") if isinstance(item.get("urgency"), str) else "normal",
                    "silent": bool(item.get("silent", False)),
                })
        for stale in list(file_stats):
            if stale not in active_ids:
                file_stats.pop(stale, None)
                last_seq.pop(stale, None)
        return changed

    watching = ensure_watches()
    scan()
    last_ping = time.monotonic()
    interval = fast
    while True:
        remaining = max(0.0, heartbeat - (time.monotonic() - last_ping))
        if watching:
            if notifier.wait(remaining, relevant):
                ensure_watches()
            watching = root in notifier.watches.values()
        else:
            time.sleep(min(interval, remaining) if remaining else 0)
            watching = ensure_watches()
        changed = scan()
        interval = fast if changed else min(slow, interval * 1.5)
        if time.monotonic() - last_ping >= heartbeat:
            emit({"event": "ping"})
            last_ping = time.monotonic()


if __name__ == "__main__":
    try:
        watch(json.loads(sys.argv[1]) if len(sys.argv) > 1 else {})
    except BrokenPipeError:
        pass
