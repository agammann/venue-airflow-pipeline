import os
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg2

EXPECTED = [
    ("HL-01", "2026-06-01", 1250000, 75000, 1175000),
    ("HL-02", "2026-06-02", 840000, 42000, 798000),
]


def snapshot():
    with closing(psycopg2.connect(os.environ["VENUE_DSN"])) as db, db.cursor() as cur:
        cur.execute("""
            SELECT event_id, to_char(event_date, 'YYYY-MM-DD'),
                   gross_cents, fees_cents, net_cents
            FROM settlements ORDER BY event_id
        """)
        return cur.fetchall()


def execute(source):
    return subprocess.run(
        [sys.executable, "dags/venue.py"],
        env=dict(os.environ, SETTLEMENTS=str(source.resolve())),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120,
    )


class SettlementTest(unittest.TestCase):
    def test_rollback_and_replay(self):
        source = Path("settlements.csv")
        initial = execute(source)
        self.assertEqual(initial.returncode, 0, initial.stdout)
        before = snapshot()
        self.assertEqual(before, EXPECTED)

        with TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.csv"
            bad.write_text(source.read_text()
                           .replace("75000,1175000", "74000,1176000")
                           .replace("798000", "798001"))
            failed = execute(bad)
        self.assertEqual(failed.returncode, 1, failed.stdout)
        for marker in ("Pending HL-01 net_cents=1176000", "CheckViolation", "net_matches"):
            self.assertIn(marker, failed.stdout)
        self.assertEqual(snapshot(), before)

        replay = execute(source)
        self.assertEqual(replay.returncode, 0, replay.stdout)
        self.assertEqual(snapshot(), before)

        with TemporaryDirectory() as tmp:
            candidate = Path(tmp) / "candidate.csv"
            header, first, second = source.read_text().splitlines()
            for invalid, reason in [
                ([header, first, first], "Expected exactly both scheduled events"),
                ([header, first, second + ",extra"], "Incomplete or oversized settlement"),
            ]:
                candidate.write_text("\n".join(invalid) + "\n")
                rejected = execute(candidate)
                self.assertNotEqual(rejected.returncode, 0, rejected.stdout)
                self.assertIn(reason, rejected.stdout)
                self.assertEqual(snapshot(), before)

            correction = source.read_text().replace("75000,1175000", "74000,1176000")
            for value in ("2026-06-02 18:30:00", "today", "20260602", "2026-02-30"):
                with self.subTest(event_date=value):
                    candidate.write_text(correction.replace("2026-06-02", value))
                    rejected = execute(candidate)
                    self.assertEqual(rejected.returncode, 1, rejected.stdout)
                    self.assertIn("Invalid event_date at row 3", rejected.stdout)
                    self.assertNotIn("Pending HL-", rejected.stdout)
                    self.assertEqual(snapshot(), before)

            # A valid correction must change HL-01, so a no-op loader cannot pass.
            candidate.write_text(correction)
            corrected = execute(candidate)
            self.assertEqual(corrected.returncode, 0, corrected.stdout)
            self.assertEqual(snapshot(), [
                ("HL-01", "2026-06-01", 1250000, 74000, 1176000), before[1],
            ])

        restored = execute(source)
        self.assertEqual(restored.returncode, 0, restored.stdout)
        self.assertEqual(snapshot(), before)
        print("Verified initial payout, rollback, replay, rejected inputs and valid correction.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
