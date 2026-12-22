"""
Tests for the data generator: reproducibility and the injected-error rates.

The Spark job is verified against these same numbers (see README), so if the
generator's output changes, the expected results there must change too.

Run: python -m unittest discover -s tests -v
"""

import json
import random
import sys
import unittest
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "generator"))
import generate_drives as gen  # noqa: E402  (import after the path change)

DAY = datetime(2026, 12, 16, tzinfo=timezone.utc)


def build(seed: int) -> list[tuple[str, str]]:
    return gen.build_lines(sessions=10, seconds=120, day=DAY, rng=random.Random(seed))


class GeneratorTest(unittest.TestCase):

    def test_same_seed_same_output(self):
        self.assertEqual(build(42), build(42))

    def test_ground_truth_for_seed_42(self):
        # The numbers the Spark job reproduces: 4893 lines -> 150 rejected,
        # 93 duplicates removed, 4650 valid rows.
        counts = Counter(kind for _line, kind in build(42))
        self.assertEqual(sum(counts.values()), 4893)
        self.assertEqual(counts["clean"], 4650)
        self.assertEqual(counts["duplicate"], 93)
        self.assertEqual(sum(n for kind, n in counts.items() if kind in gen.ISSUES), 150)

    def test_clean_lines_are_valid_records(self):
        for line, kind in build(1):
            if kind != "clean":
                continue
            record = json.loads(line)
            self.assertEqual(list(record), gen.FIELDS)
            self.assertIn(record[gen.CAMERA_ID], gen.CAMERAS)
            self.assertTrue(0 <= record[gen.SPEED_KMH] <= 250)

    def test_truncated_lines_are_not_json(self):
        for line, kind in build(1):
            if kind == "truncated":
                with self.assertRaises(json.JSONDecodeError):
                    json.loads(line)


if __name__ == "__main__":
    unittest.main()
