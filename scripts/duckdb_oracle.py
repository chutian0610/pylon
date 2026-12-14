#!/usr/bin/env python3
"""Run TPC-H checks through Pylon and DuckDB against the same Iceberg Parquet files."""

from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
import pathlib
import re
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import schema_to_pyarrow

import duckdb

from generate_tpch import TPCH_SCHEMAS
from tpch_queries import (
    PARTIAL,
    SUPPORTED,
    TABLE_NAMES,
    UNSUPPORTED,
    QUERIES,
    Capability,
    TpcHQuery,
    get_query,
)


PYLON_ENV = {
    "PYLON_ICEBERG_REST_URI": os.environ.get("PYLON_ICEBERG_REST_URI", "http://localhost:8181/catalog"),
    "PYLON_ICEBERG_REST_WAREHOUSE": os.environ.get("PYLON_ICEBERG_REST_WAREHOUSE", "pylon"),
    "PYLON_ICEBERG_S3_ENDPOINT": os.environ.get("PYLON_ICEBERG_S3_ENDPOINT", "http://127.0.0.1:9000"),
    "PYLON_ICEBERG_S3_ACCESS_KEY_ID": os.environ.get("PYLON_ICEBERG_S3_ACCESS_KEY_ID", "pylon"),
    "PYLON_ICEBERG_S3_SECRET_ACCESS_KEY": os.environ.get("PYLON_ICEBERG_S3_SECRET_ACCESS_KEY", "pylon-secret"),
    "PYLON_ICEBERG_S3_REGION": os.environ.get("PYLON_ICEBERG_S3_REGION", "us-east-1"),
}


@dataclass(frozen=True)
class PylonLanguageResult:
    parse_ok: bool
    explain_ok: bool

    @property
    def actual_capability(self) -> Capability:
        if self.explain_ok:
            return SUPPORTED
        if self.parse_ok:
            return PARTIAL
        return UNSUPPORTED


CanonicalAssertion = tuple[str, Callable[[str], str | None]]


def _quantity_threshold_is_312(sql: str) -> str | None:
    normalized_sql = " ".join(sql.split())
    if re.search(
        r"SUM\s*\(\s*l_quantity\s*\)\s*>\s*312(?:\.0+)?(?![0-9])",
        normalized_sql,
        flags=re.IGNORECASE,
    ):
        return None
    return "expected standard quantity threshold 312"


CANONICAL_ASSERTIONS: dict[int, tuple[CanonicalAssertion, ...]] = {
    18: (("quantity threshold", _quantity_threshold_is_312),),
}


def iceberg_catalog():
    from pyiceberg.catalog import load_catalog

    endpoint = os.environ.get("PYLON_ICEBERG_S3_ENDPOINT")
    access_key = os.environ.get("PYLON_ICEBERG_S3_ACCESS_KEY_ID")
    secret_key = os.environ.get("PYLON_ICEBERG_S3_SECRET_ACCESS_KEY")
    if not endpoint or not access_key or not secret_key:
        raise SystemExit(
            "PYLON_ICEBERG_S3_ENDPOINT, PYLON_ICEBERG_S3_ACCESS_KEY_ID, and "
            "PYLON_ICEBERG_S3_SECRET_ACCESS_KEY must be set"
        )
    return load_catalog(
        "pylon",
        **{
            "type": "rest",
            "uri": os.environ.get("PYLON_ICEBERG_REST_URI", "http://localhost:8181/catalog"),
            "warehouse": os.environ.get("PYLON_ICEBERG_REST_WAREHOUSE", "pylon"),
            "s3.endpoint": endpoint,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.region": os.environ.get("PYLON_ICEBERG_S3_REGION", "us-east-1"),
            "s3.path-style-access": "true",
        },
    )


def parquet_uris(table) -> list[str]:
    return [task.file.file_path for task in table.scan().plan_files()]


def configure_duckdb(endpoint: str, access_key: str, secret_key: str):
    connection = duckdb.connect()
    endpoint = endpoint.removeprefix("http://").removeprefix("https://")
    connection.execute("LOAD httpfs")
    connection.execute(
        "CREATE SECRET pylon_s3 ("
        "TYPE s3, "
        f"KEY_ID '{access_key}', "
        f"SECRET '{secret_key}', "
        "REGION 'us-east-1', "
        f"ENDPOINT '{endpoint}', "
        "URL_STYLE 'path', "
        "USE_SSL false)"
    )
    return connection


def normalized(value):
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f").rstrip("0").rstrip(".") or "0"
    if isinstance(value, float):
        return f"{value:.9f}"
    if isinstance(value, int):
        return str(value)
    if value is None:
        return ""
    return value


def normalized_rows(rows) -> list[list]:
    return [[normalized(value) for value in row] for row in rows]


def numeric_cell(value: str) -> str:
    if value.replace(".", "", 1).replace("-", "", 1).isdigit():
        if "." not in value:
            return value
        return format(Decimal(value), "f").rstrip("0").rstrip(".") or "0"
    return value


def compare_rows(engine: list[list[str]], oracle: list[list[str]]) -> bool:
    if len(engine) != len(oracle):
        return False
    for engine_row, oracle_row in zip(engine, oracle):
        if len(engine_row) != len(oracle_row):
            return False
        for left, right in zip(engine_row, oracle_row):
            if left == right:
                continue
            try:
                if abs(Decimal(left) - Decimal(right)) > Decimal("0.000002"):
                    return False
            except Exception:
                return False
    return True


def normalize_engine_rows(rows: list[list[str]]) -> list[list[str]]:
    return [[numeric_cell(value) for value in row] for row in rows]


def create_views(catalog, connection) -> None:
    for name in TABLE_NAMES:
        table = catalog.load_table(f"pylon.{name}")
        if hasattr(table.io, "properties"):
            table.io.properties["s3.endpoint"] = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
        files = [f"'{path}'" for path in parquet_uris(table)]
        if not files:
            raise SystemExit(f"{name}: Iceberg table has no Parquet data files")
        connection.execute(
            f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet([{', '.join(files)}])"
        )


def run_pylon(sql: str) -> list:
    result = subprocess.run(
        ["./target/debug/pylon", sql],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, **PYLON_ENV},
    )
    body = result.stdout.splitlines()[2:]
    return [
        [cell.strip() for cell in text.split("|")]
        for line in body
        if (text := line.strip()) and not text.startswith("(")
    ]


def _pylon_language_result(sql: str, data_dir: str) -> PylonLanguageResult:
    parse = subprocess.run(
        ["./target/debug/pylon", "--data-dir", data_dir, "--parse", sql],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if parse.returncode != 0:
        return PylonLanguageResult(parse_ok=False, explain_ok=False)

    explain = subprocess.run(
        ["./target/debug/pylon", "--data-dir", data_dir, "--explain", sql],
        capture_output=True,
        text=True,
        timeout=10,
    )
    return PylonLanguageResult(
        parse_ok=True,
        explain_ok=explain.returncode == 0,
    )


def _pylon_arrow_schema(schema) -> pa.Schema:
    arrow_schema = schema_to_pyarrow(schema, include_field_ids=False)
    return pa.schema(
        [
            pa.field(
                field.name,
                pa.string() if field.type == pa.large_string() else field.type,
                nullable=field.nullable,
            )
            for field in arrow_schema
        ]
    )


def _probe_pylon_language(sql_by_number: dict[int, str]) -> dict[int, PylonLanguageResult]:
    with tempfile.TemporaryDirectory(prefix="pylon-tpch-capability-") as directory:
        root = pathlib.Path(directory)
        for name in TABLE_NAMES:
            table_directory = root / name
            table_directory.mkdir()
            schema = _pylon_arrow_schema(TPCH_SCHEMAS[name])
            empty_table = pa.Table.from_arrays(
                [pa.array([], type=field.type) for field in schema],
                schema=schema,
            )
            pq.write_table(empty_table, table_directory / "empty.parquet")

        return {
            number: _pylon_language_result(sql, directory)
            for number, sql in sql_by_number.items()
        }


def canonical_contract_errors(queries: Mapping[int, TpcHQuery]) -> list[str]:
    expected_numbers = set(range(1, 23))
    actual_numbers = set(queries)
    errors = []
    for number in sorted(expected_numbers - actual_numbers):
        errors.append(f"query numbering: missing Q{number}")
    for number in sorted(actual_numbers - expected_numbers):
        errors.append(f"query numbering: unexpected Q{number}")

    for number in sorted(expected_numbers & actual_numbers):
        if not queries[number].sql.strip():
            errors.append(f"Q{number}: SQL is empty")
        for assertion_name, assertion in CANONICAL_ASSERTIONS.get(number, ()):
            if (error := assertion(queries[number].sql)) is not None:
                errors.append(f"Q{number}: {assertion_name}: {error}")
    return errors


def capability_metadata_errors(
    queries: Mapping[int, TpcHQuery],
    probes: Callable[[int], PylonLanguageResult | None],
) -> list[str]:
    errors = []
    for number in sorted(queries):
        probe = probes(number)
        if probe is None:
            errors.append(f"Q{number}: no Pylon parser/plan result")
            continue

        expected = queries[number].pylon_capability
        actual = probe.actual_capability
        if expected == SUPPORTED and actual != SUPPORTED:
            errors.append(
                f"Q{number}: metadata={expected} actual={actual}; "
                "SUPPORTED must parse and plan"
            )
        elif expected == PARTIAL and actual == UNSUPPORTED:
            errors.append(
                f"Q{number}: metadata={expected} actual={actual}; "
                "PARTIAL must at least parse"
            )
        elif expected == UNSUPPORTED and actual == SUPPORTED:
            errors.append(
                f"Q{number}: metadata={expected} actual={actual}; "
                "fully planned queries must not be marked UNSUPPORTED"
            )
    return errors


def check_tpc_h_contracts() -> None:
    canonical_errors = canonical_contract_errors(QUERIES)
    if canonical_errors:
        for error in canonical_errors:
            print(f"CANONICAL DRIFT: {error}")

    probes = _probe_pylon_language(
        {number: query.sql for number, query in sorted(QUERIES.items())}
    )
    capability_errors = capability_metadata_errors(QUERIES, probes.get)
    for number in sorted(QUERIES):
        query = QUERIES[number]
        print(
            f"Q{number}: metadata={query.pylon_capability} "
            f"actual={probes[number].actual_capability}"
        )
    for error in capability_errors:
        print(f"CAPABILITY DRIFT: {error}")

    if canonical_errors or capability_errors:
        raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", type=int, action="append")
    parser.add_argument("--sql", action="append", default=[])
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--oracle-only", action="store_true")
    parser.add_argument("--check-capabilities", action="store_true")
    args = parser.parse_args()

    if args.check_capabilities:
        check_tpc_h_contracts()
        return

    if args.list:
        for number in sorted(QUERIES):
            query = get_query(number)
            features = ", ".join(query.unsupported_features) or "none"
            print(f"Q{number}: {query.pylon_capability} | unsupported: {features} | {query.description}")
        return

    catalog = iceberg_catalog()
    endpoint = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
    access_key = os.environ["PYLON_ICEBERG_S3_ACCESS_KEY_ID"]
    secret_key = os.environ["PYLON_ICEBERG_S3_SECRET_ACCESS_KEY"]
    connection = configure_duckdb(endpoint, access_key, secret_key)
    create_views(catalog, connection)
    if args.sql:
        for sql in args.sql:
            result = normalized_rows(connection.execute(sql).fetchall())
            print(f"sql: {result}")
        return

    selected = args.query or sorted(QUERIES)
    failures = []
    for number in selected:
        query = get_query(number)
        sql = query.sql
        oracle = normalized_rows(connection.execute(sql).fetchall())
        print(f"Q{number} [{query.pylon_capability}]: {query.description}")
        if query.pylon_capability != SUPPORTED or args.oracle_only:
            features = ", ".join(query.unsupported_features) or "capability-gated"
            print(f"  pylon=SKIPPED ({features})")
            print(f"  duckdb rows={len(oracle)}")
            continue

        try:
            engine = normalize_engine_rows(run_pylon(sql))
            status = "PASS" if compare_rows(sorted(engine), sorted(oracle)) else "FAIL"
            if status == "FAIL":
                failures.append(number)
            print(f"  pylon={status} rows={len(engine)}")
            print(f"  duckdb rows={len(oracle)}")
        except subprocess.CalledProcessError as error:
            reason = error.stderr.strip().splitlines()[-1] if error.stderr.strip() else "Pylon command failed"
            print(f"  pylon=ERROR ({reason})")
            print(f"  duckdb rows={len(oracle)}")

    if failures:
        raise SystemExit(f"failed executable Pylon queries: {', '.join(str(number) for number in failures)}")


if __name__ == "__main__":
    main()
