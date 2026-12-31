# SPDX-License-Identifier: MulanPSL-2.0
"""Command-line regression tests for dump_memory_summary.py."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "dump_memory_summary.py"
HEADER = "POSITION                      SIZE           REQUESTED_SIZE    COUNT"
DUMP = "a.cpp:1, 16, 8\nb.cpp:2, 128, 96\na.cpp:1, 32, 24\n"


class DumpMemorySummaryTest(unittest.TestCase):
    def run_script(self, data, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args], input=data, universal_newlines=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )

    def rows(self, data, *args):
        result = self.run_script(data, *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = result.stdout.splitlines()
        self.assertEqual(lines[0], HEADER)
        return [line.split() for line in lines[1:]]

    def test_size_and_count_order_from_stdin_and_file(self):
        by_size = [["b.cpp:2", "128", "96", "1"], ["a.cpp:1", "48", "32", "2"]]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "memory dump.log"
            path.write_text(DUMP)
            for options, expected in [((), by_size), (("--count",), by_size[::-1])]:
                with self.subTest(options=options):
                    self.assertEqual(self.rows(DUMP, *options), expected)
                    self.assertEqual(self.rows("", *options, str(path)), expected)

    def test_memory_check_context_labels(self):
        data = ("context : TopMemoryContext\nx.cpp:3, 64, 32\n"
                "context : CacheMemoryContext\nx.cpp:3, 32, 8\n")
        self.assertEqual(self.rows(data), [["x.cpp:3", "96", "40", "2"]])

    def test_long_position_with_comma(self):
        pos = "build,debug/src/common/backend/utils/mmgr/aset.cpp:42"
        self.assertEqual(self.rows(pos + ", 64, 32\n"), [[pos, "64", "32", "1"]])

    def test_empty_dump(self):
        self.assertEqual(self.rows(""), [])

    def test_invalid_arguments(self):
        for args in [("--c",), ("first.log", "second.log")]:
            with self.subTest(args=args):
                result = self.run_script(DUMP, *args)
                self.assertEqual(result.returncode, 2)
                self.assertTrue(result.stderr)
                self.assertEqual(result.stdout, "")

    def test_malformed_record_does_not_print_partial_totals(self):
        result = self.run_script(DUMP + "x.cpp:3, invalid, 16\n")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("line 4:", result.stderr)
        self.assertEqual(result.stdout, "")


if __name__ == "__main__":
    unittest.main()
