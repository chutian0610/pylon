#!/usr/bin/env python3
"""Tests for TPC-H oracle canonical and capability guards."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))

from duckdb_oracle import (
    PylonLanguageResult,
    canonical_contract_errors,
    capability_metadata_errors,
)
from tpch_queries import PARTIAL, QUERIES, SUPPORTED, UNSUPPORTED, TpcHQuery


def query(
    number: int,
    sql: str,
    capability=SUPPORTED,
    unsupported_features: tuple[str, ...] = (),
) -> TpcHQuery:
    return TpcHQuery(f"Q{number}", sql, capability, unsupported_features)


def all_queries(**overrides: TpcHQuery) -> dict[int, TpcHQuery]:
    queries = {number: query(number, f"SELECT {number}") for number in range(1, 23)}
    queries.update(overrides)
    return queries


class CanonicalContractTests(unittest.TestCase):
    def test_current_queries_satisfy_canonical_contract(self) -> None:
        self.assertEqual(canonical_contract_errors(QUERIES), [])

    def test_detects_missing_empty_and_noncanonical_queries(self) -> None:
        queries = all_queries()
        queries[18] = query(18, "SELECT SUM(l_quantity) > 300", UNSUPPORTED)
        del queries[7]
        queries[23] = query(23, "")

        errors = canonical_contract_errors(queries)

        self.assertIn("query numbering: missing Q7", errors)
        self.assertIn("query numbering: unexpected Q23", errors)
        self.assertFalse(any(error.startswith("Q23:") for error in errors))
        self.assertIn("Q18: quantity threshold: expected standard quantity threshold 312", errors)


class CapabilityMetadataTests(unittest.TestCase):
    def test_capability_metadata_matches_language_boundary(self) -> None:
        probes = {
            1: PylonLanguageResult(parse_ok=True, explain_ok=True),
            2: PylonLanguageResult(parse_ok=False, explain_ok=False),
            3: PylonLanguageResult(parse_ok=True, explain_ok=False),
        }
        queries = {
            1: query(1, "SELECT 1", SUPPORTED),
            2: query(2, "SELECT 2", UNSUPPORTED),
            3: query(3, "SELECT 3", PARTIAL),
        }

        self.assertEqual(capability_metadata_errors(queries, probes.get), [])

    def test_detects_supported_unsupported_and_partial_drift(self) -> None:
        probes = {
            1: PylonLanguageResult(parse_ok=True, explain_ok=False),
            2: PylonLanguageResult(parse_ok=True, explain_ok=True),
            3: PylonLanguageResult(parse_ok=False, explain_ok=False),
        }
        queries = {
            1: query(1, "SELECT 1", SUPPORTED),
            2: query(2, "SELECT 2", UNSUPPORTED),
            3: query(3, "SELECT 3", PARTIAL),
        }

        errors = capability_metadata_errors(queries, probes.get)

        self.assertEqual(len(errors), 3)
        self.assertIn("Q1: metadata=pylon-supported actual=pylon-partial", errors[0])
        self.assertIn("Q2: metadata=pylon-unsupported actual=pylon-supported", errors[1])
        self.assertIn("Q3: metadata=pylon-partial actual=pylon-unsupported", errors[2])

    def test_conservative_partial_requires_declared_runtime_limit(self) -> None:
        probes = {
            2: PylonLanguageResult(parse_ok=True, explain_ok=False),
            16: PylonLanguageResult(parse_ok=True, explain_ok=True),
            17: PylonLanguageResult(parse_ok=True, explain_ok=False),
        }
        queries = {
            2: query(2, "SELECT 2", UNSUPPORTED),
            16: query(
                16,
                "SELECT 16",
                PARTIAL,
                ("distributed COUNT(DISTINCT)",),
            ),
            17: query(17, "SELECT 17", PARTIAL),
        }

        errors = capability_metadata_errors(queries, probes.get)

        self.assertEqual(
            errors,
            [
                (
                    "Q2: metadata=pylon-unsupported actual=pylon-partial; "
                    "capability metadata must match the parser/plan probe "
                    "(PARTIAL may stay conservative when runtime limitations are declared)"
                )
            ],
        )


if __name__ == "__main__":
    unittest.main()
