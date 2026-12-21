#!/usr/bin/env python3
"""Tests for M3 acceptance triage helpers."""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from m3_acceptance import first_mismatch, parse_query_numbers, write_failure_artifacts


class QuerySelectionTests(unittest.TestCase):
    def test_empty_selects_all_queries(self) -> None:
        self.assertEqual(parse_query_numbers(""), list(range(1, 23)))

    def test_parses_and_deduplicates_selected_queries(self) -> None:
        self.assertEqual(parse_query_numbers("22,1,1"), [1, 22])

    def test_rejects_numbers_outside_the_tpch_contract(self) -> None:
        with self.assertRaisesRegex(ValueError, "invalid query number"):
            parse_query_numbers("1,0,23")


class MismatchTests(unittest.TestCase):
    def test_finds_first_value_mismatch(self) -> None:
        mismatch = first_mismatch([["A", "1"]], [["A", "2"]], numeric_tolerance=False)
        self.assertEqual(mismatch, {"reason": "value differs", "row": 0, "column": 1, "left": "1", "right": "2"})

    def test_uses_oracle_numeric_tolerance(self) -> None:
        self.assertIsNone(first_mismatch([["1.000001"]], [["1.000002"]], numeric_tolerance=True))


class FailureArtifactTests(unittest.TestCase):
    def test_writes_first_failure_and_normalized_comparison_details(self) -> None:
        local = subprocess.CompletedProcess([], 0, "col\nA|1\n", "")
        distributed = subprocess.CompletedProcess([], 0, "col\nA|2\n", "")
        with tempfile.TemporaryDirectory() as directory:
            log_dir = pathlib.Path(directory)
            (log_dir / "worker-0.log").write_text("worker output\n", encoding="utf-8")
            failure_dir = write_failure_artifacts(
                log_dir,
                1,
                "SELECT 1",
                local,
                distributed,
                [["A", "1"]],
                [["A", "2"]],
                [["A", "1"]],
            )

            comparison = json.loads((failure_dir / "comparison.json").read_text(encoding="utf-8"))
            self.assertEqual(comparison["first_failing_topology"], "local")
            self.assertEqual(
                comparison["first_mismatch"],
                {"reason": "value differs", "row": 0, "column": 1, "left": "2", "right": "1"},
            )
            self.assertEqual(comparison["worker_output"], ["worker-0.log"])
            self.assertIn("First failing topology: local", (failure_dir / "summary.md").read_text(encoding="utf-8"))
            self.assertEqual((failure_dir / "pylon-local.tsv").read_text(encoding="utf-8"), "A\t1\n")
            self.assertEqual((failure_dir / "duckdb.tsv").read_text(encoding="utf-8"), "A\t1\n")


if __name__ == "__main__":
    unittest.main()
