"""Overlap rule (leftover minutes stay free). Handler-level rules are in test_doctor_changes.py."""
import json
import os
import sys
import unittest
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _sub in ("shared", "auth", "doctor", "patient"):
    sys.path.insert(0, str(ROOT / "src" / "lambdas" / _sub))
sys.path.insert(0, str(Path(__file__).resolve().parent))
for key, value in {
    "AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
    "DB_HOST_PARAMETER": "h", "DB_PORT_PARAMETER": "p", "DB_NAME_PARAMETER": "n",
    "DB_USERNAME_PARAMETER": "u", "DB_SECRET_ARN": "arn", "ASSETS_BUCKET": "bucket",
}.items():
    os.environ.setdefault(key, value)

import aws_stubs  # noqa: E402,F401
import doctor_domain as dd  # noqa: E402


class Cursor:
    """Scripted cursor: fetchone/fetchall pop queued results and every statement is recorded."""
    def __init__(self, ones=(), alls=()):
        self.ones, self.alls, self.sql = list(ones), list(alls), []
        self.rowcount, self.lastrowid, self.committed = 1, 0, False
    def cursor(self): return self
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def execute(self, sql, args=None): self.sql.append((" ".join(sql.split()), args))
    def fetchone(self): return self.ones.pop(0) if self.ones else None
    def fetchall(self): return self.alls.pop(0) if self.alls else []
    def commit(self): self.committed = True
    def rollback(self): pass
    def close(self): pass


def t(text):
    return time.fromisoformat(text)


def existing_row(start, end, name="Quick Consult", minutes=15, pid=1):
    return {"availability_pattern_id": pid, "start_time": t(start), "end_time": t(end),
            "effective_from": datetime(2026, 1, 1).date(), "effective_to": None,
            "consultation_name": name, "duration_minutes": minutes}


def check(existing, start, end, duration, exclude_id=None):
    cur = Cursor(alls=[existing])
    dd._check_overlap(cur, 7, 0, t(start), t(end), duration, datetime(2026, 11, 5).date(), None, exclude_id)


class EffectiveEndTests(unittest.TestCase):
    def test_leftover_minutes_are_not_counted(self):
        self.assertEqual(dd._effective_end(t("09:00"), t("09:34"), 15), 9 * 60 + 30)

    def test_exact_fit_is_unchanged(self):
        self.assertEqual(dd._effective_end(t("12:00"), t("14:00"), 30), 14 * 60)

    def test_window_with_one_slot(self):
        self.assertEqual(dd._effective_end(t("09:00"), t("09:50"), 30), 9 * 60 + 30)


class OverlapTests(unittest.TestCase):
    # Existing: Quick Consult 09:00-09:34 -> slots 09:00 and 09:15, occupying 09:00-09:30.
    existing = [existing_row("09:00", "09:34")]

    def test_window_starting_where_the_last_slot_ends_is_allowed(self):
        check(self.existing, "09:30", "10:00", 15)            # the screenshot scenario

    def test_other_consultation_type_can_use_the_freed_minutes(self):
        check(self.existing, "09:30", "10:30", 30)

    def test_window_starting_inside_the_occupied_time_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "overlaps your existing Monday availability 09:00–09:30"):
            check(self.existing, "09:29", "10:00", 15)

    def test_window_covering_an_existing_one_is_rejected(self):
        with self.assertRaises(ValueError):
            check(self.existing, "08:00", "10:00", 60)

    def test_new_windows_own_leftover_minutes_are_also_free(self):
        # New 08:00-09:10 with 30-min slots only occupies 08:00-09:00, so it may sit before 09:00.
        check(self.existing, "08:00", "09:10", 30)

    def test_editing_a_window_ignores_itself(self):
        check(self.existing, "09:00", "09:34", 15, exclude_id=1)


if __name__ == "__main__":
    unittest.main()
