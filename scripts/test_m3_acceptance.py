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
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(__file__))

from m3_acceptance import (
    QueryComparison,
    TopologyResult,
    first_mismatch,
    parse_query_numbers,
    run_acceptance,
    run_full_checks,
    validate_scale_factor,
    write_failure_artifacts,
    write_process_failure_artifacts,
)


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
            comparison = QueryComparison.build(
                TopologyResult(local, [["A", "1"]]),
                TopologyResult(distributed, [["A", "2"]]),
                [["A", "1"]],
            )
            failure_dir = write_failure_artifacts(
                log_dir,
                1,
                "SELECT 1",
                comparison,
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


class AcceptanceRunTests(unittest.TestCase):
    def test_failing_query_writes_all_triage_artifacts(self) -> None:
        local = subprocess.CompletedProcess([], 0, "col\nA|1\n", "")
        distributed = subprocess.CompletedProcess([], 0, "col\nA|2\n", "")
        connection = SimpleNamespace(
            execute=lambda sql: SimpleNamespace(fetchall=lambda: [("A", "1")]),
            close=lambda: None,
        )

        def fake_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            return distributed if "--remote" in command else local

        with tempfile.TemporaryDirectory() as directory:
            log_dir = pathlib.Path(directory)
            (log_dir / "worker-0.log").write_text("worker output\n", encoding="utf-8")
            benchmark_path = log_dir / "benchmark.tsv"
            with (
                patch("m3_acceptance.subprocess.run", side_effect=fake_run),
                patch("duckdb.connect", return_value=connection),
            ):
                passed = run_acceptance(log_dir, log_dir, 1, [1], benchmark_path)

            self.assertFalse(passed)
            failure_dir = log_dir / "failures" / "Q1"
            self.assertEqual(
                {path.name for path in failure_dir.iterdir()},
                {
                    "comparison.json",
                    "duckdb.tsv",
                    "pylon-distributed.stderr",
                    "pylon-distributed.stdout",
                    "pylon-distributed.tsv",
                    "pylon-local.stderr",
                    "pylon-local.stdout",
                    "pylon-local.tsv",
                    "query.sql",
                    "summary.md",
                },
            )
            comparison = json.loads((failure_dir / "comparison.json").read_text(encoding="utf-8"))
            self.assertEqual(comparison["first_failing_topology"], "local")
            self.assertEqual(comparison["worker_output"], ["worker-0.log"])
            self.assertIn("First failing topology: local", (failure_dir / "summary.md").read_text(encoding="utf-8"))
            self.assertEqual(benchmark_path.read_text(encoding="utf-8"), "")


class ProcessFailureArtifactTests(unittest.TestCase):
    def test_writes_global_check_process_diagnostics(self) -> None:
        process = subprocess.CompletedProcess(
            ["./target/debug/pylon", "--remote", "SELECT 1"],
            1,
            "output\n",
            "worker 127.0.0.1:1 is unreachable: transport error\n",
        )
        with tempfile.TemporaryDirectory() as directory:
            log_dir = pathlib.Path(directory)
            (log_dir / "worker-0.log").write_text("worker output\n", encoding="utf-8")
            failure_dir = write_process_failure_artifacts(log_dir, "worker-unreachable", process)

            self.assertEqual(
                {path.name for path in failure_dir.iterdir()},
                {"command.txt", "details.json", "pylon.stderr", "pylon.stdout", "summary.md"},
            )
            self.assertEqual(
                (failure_dir / "command.txt").read_text(encoding="utf-8"),
                "./target/debug/pylon --remote 'SELECT 1'\n",
            )
            details = json.loads((failure_dir / "details.json").read_text(encoding="utf-8"))
            self.assertEqual(details["worker_output"], ["worker-0.log"])
            self.assertIn("# worker-unreachable failure", (failure_dir / "summary.md").read_text(encoding="utf-8"))

    def test_persists_worker_and_join_check_failures(self) -> None:
        worker_unreachable = subprocess.CompletedProcess(
            ["./target/debug/pylon", "--remote", "SELECT 1"],
            1,
            "",
            "worker 127.0.0.1:1 is unreachable: transport error\n",
        )
        join_type_error = subprocess.CompletedProcess(
            ["./target/debug/pylon", "SELECT n.n_name FROM nation JOIN region ON n_nationkey = r_name"],
            0,
            "rows\n",
            "",
        )
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            with patch("m3_acceptance.subprocess.run", side_effect=[worker_unreachable, join_type_error]):
                passed = run_full_checks(root, root)

            self.assertFalse(passed)
            self.assertFalse((root / "failures" / "worker-unreachable").exists())
            self.assertTrue((root / "failures" / "join-type-error" / "pylon.stderr").is_file())

    def test_worker_and_join_diagnostic_checks_pass(self) -> None:
        worker_unreachable = subprocess.CompletedProcess(
            ["./target/debug/pylon", "--remote", "SELECT 1"],
            1,
            "",
            "worker 127.0.0.1:1 is unreachable: transport error\n",
        )
        join_type_error = subprocess.CompletedProcess(
            ["./target/debug/pylon", "SELECT n.n_name FROM nation JOIN region ON n_nationkey = r_name"],
            1,
            "",
            "cannot compare Int64 with Utf8\n",
        )
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            with patch("m3_acceptance.subprocess.run", side_effect=[worker_unreachable, join_type_error]):
                passed = run_full_checks(root, root)

            self.assertTrue(passed)
            self.assertFalse((root / "failures").exists())


class ScaleFactorTests(unittest.TestCase):
    def test_allows_data_dir_without_generated_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            validate_scale_factor(pathlib.Path(directory), "0.01")

    def test_allows_equivalent_numeric_scale_factors(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            data_dir = pathlib.Path(directory)
            (data_dir / ".pylon-m3-acceptance.json").write_text('{"scale_factor": "0.010"}', encoding="utf-8")
            validate_scale_factor(data_dir, "0.01")

    def test_rejects_mismatched_scale_factor(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            data_dir = pathlib.Path(directory)
            (data_dir / ".pylon-m3-acceptance.json").write_text('{"scale_factor": "0.02"}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "data dir scale factor is 0.02, expected 0.01"):
                validate_scale_factor(data_dir, "0.01")

    def test_rejects_invalid_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            data_dir = pathlib.Path(directory)
            (data_dir / ".pylon-m3-acceptance.json").write_text("not-json", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "invalid M3 data-dir metadata"):
                validate_scale_factor(data_dir, "0.01")


if __name__ == "__main__":
    unittest.main()
