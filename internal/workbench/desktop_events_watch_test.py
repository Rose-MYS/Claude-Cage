import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest


SCRIPT = Path(__file__).with_name("desktop_events_watch.py")


def write_snapshot(directory, payload):
    tmp = directory / ".notifications.json.tmp"
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(directory / "notifications.json")


class DesktopEventsWatchTests(unittest.TestCase):
    def test_emits_fresh_notifications_drops_stale_and_handles_restart(self):
        with tempfile.TemporaryDirectory() as root_str:
            root = Path(root_str)
            default_dir = root / "desktop-session"
            account_id = "0123456789abcdef01234567"
            account_dir = root / f"desktop-{account_id}"
            ignored_dir = root / "desktop-notvalid"
            default_dir.mkdir()
            ignored_dir.mkdir()

            # Pre-existing stale item should be skipped while fresh item emits.
            now = time.time()
            write_snapshot(default_dir, {
                "updated_at": now,
                "seq": 2,
                "items": [
                    {"seq": 1, "nid": 1, "app_name": "Claude", "summary": "Old", "body": "Stale", "created_at": now - 120},
                    {"seq": 2, "nid": 2, "app_name": "Claude", "summary": "Fresh", "body": "Ready", "urgency": "normal", "silent": False, "created_at": now},
                ],
            })
            write_snapshot(ignored_dir, {
                "updated_at": now,
                "seq": 1,
                "items": [{"seq": 1, "nid": 1, "summary": "Ignored", "body": "Should not emit", "created_at": now}],
            })

            proc = subprocess.Popen(
                [sys.executable, "-u", str(SCRIPT), json.dumps({"root": str(root), "heartbeat": 1.0, "max_age": 60.0})],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
            )
            try:
                first = json.loads(proc.stdout.readline())
                self.assertEqual(first["event"], "desktop_notification")
                self.assertEqual(first["desktop_id"], "default")
                self.assertEqual(first["title"], "Fresh")
                self.assertEqual(first["body"], "Ready")

                # Dynamically created dedicated account desktop directory is discovered automatically.
                account_dir.mkdir()
                now2 = time.time()
                write_snapshot(account_dir, {
                    "updated_at": now2,
                    "seq": 1,
                    "items": [{"seq": 1, "nid": 1, "app_name": "Claude", "summary": "Account done", "body": "All tests passed", "urgency": "critical", "silent": True, "created_at": now2}],
                })

                second = None
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    line = proc.stdout.readline()
                    if not line:
                        break
                    ev = json.loads(line)
                    if ev.get("event") == "desktop_notification":
                        second = ev
                        break
                self.assertIsNotNone(second)
                self.assertEqual(second["desktop_id"], account_id)
                self.assertEqual(second["title"], "Account done")
                self.assertEqual(second["urgency"], "critical")
                self.assertTrue(second["silent"])

                # Session restart resets seq back to 1; watcher should emit again.
                now3 = time.time()
                write_snapshot(default_dir, {
                    "updated_at": now3,
                    "seq": 1,
                    "items": [{"seq": 1, "nid": 1, "app_name": "Claude", "summary": "After restart", "body": "Back online", "created_at": now3}],
                })
                third = None
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    line = proc.stdout.readline()
                    if not line:
                        break
                    ev = json.loads(line)
                    if ev.get("event") == "desktop_notification":
                        third = ev
                        break
                self.assertIsNotNone(third)
                self.assertEqual(third["desktop_id"], "default")
                self.assertEqual(third["title"], "After restart")
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
