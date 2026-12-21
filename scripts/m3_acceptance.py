#!/usr/bin/env python3
"""Run the semantic portion of M3 distributed TPC-H acceptance."""

from __future__ import annotations

import argparse
import csv
import json
import os
import pathlib
import subprocess
import tempfile
import time
from decimal import Decimal

import duckdb

from duckdb_oracle import normalize_engine_rows, normalized_rows, parse_pylon_rows
from tpch_queries import QUERIES, TABLE_NAMES


def parse_query_numbers(value: str) -> list[int]:
    values = value.strip()
    if not values:
        return list(range(1, 23))
    try:
        numbers = [int(item.strip()) for item in values.split(",")]
    except ValueError as error:
        raise ValueError("queries must be comma-separated integers") from error
    invalid = [number for number in numbers if number not in QUERIES]
    if invalid:
        valid = ", ".join(str(number) for number in sorted(QUERIES))
        raise ValueError(f"invalid query number(s): {', '.join(map(str, invalid))}; valid: {valid}")
    return sorted(set(numbers))


def validate_scale_factor(data_dir: pathlib.Path, scale_factor: str) -> None:
    metadata_path = data_dir / ".pylon-m3-acceptance.json"
    if not metadata_path.exists():
        return
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        expected = float(scale_factor)
        actual = float(metadata["scale_factor"])
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid M3 data-dir metadata: {metadata_path}") from error
    if actual != expected:
        raise ValueError(f"data dir scale factor is {metadata['scale_factor']}, expected {scale_factor}")


def first_mismatch(
    left: list[list[str]], right: list[list[str]], numeric_tolerance: bool
) -> dict[str, str | int] | None:
    if len(left) != len(right):
        return {
            "reason": "row count differs",
            "row": max(len(left), len(right)) - 1,
            "left_rows": len(left),
            "right_rows": len(right),
        }
    for row_index, (left_row, right_row) in enumerate(zip(left, right)):
        if len(left_row) != len(right_row):
            return {
                "reason": "column count differs",
                "row": row_index,
                "left_columns": len(left_row),
                "right_columns": len(right_row),
            }
        for column_index, (left_value, right_value) in enumerate(zip(left_row, right_row)):
            if left_value == right_value:
                continue
            if numeric_tolerance:
                try:
                    if abs(Decimal(left_value) - Decimal(right_value)) <= Decimal("0.000002"):
                        continue
                except Exception:
                    pass
            return {
                "reason": "value differs",
                "row": row_index,
                "column": column_index,
                "left": left_value,
                "right": right_value,
            }
    return None


def write_rows(path: pathlib.Path, rows: list[list[str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        writer.writerows(rows)


def _mismatch_detail(detail: dict[str, str | int] | None) -> str:
    if detail is None:
        return "none"
    fields = ", ".join(f"{key}={value}" for key, value in detail.items())
    return fields


def write_failure_artifacts(
    log_dir: pathlib.Path,
    number: int,
    sql: str,
    local: subprocess.CompletedProcess[str],
    distributed: subprocess.CompletedProcess[str],
    local_rows: list[list[str]],
    distributed_rows: list[list[str]],
    oracle_rows: list[list[str]],
) -> pathlib.Path:
    failure_dir = log_dir / "failures" / f"Q{number}"
    failure_dir.mkdir(parents=True, exist_ok=True)
    local_mismatch = first_mismatch(local_rows, oracle_rows, numeric_tolerance=True)
    distributed_mismatch = first_mismatch(distributed_rows, oracle_rows, numeric_tolerance=True)
    topology_mismatch = first_mismatch(local_rows, distributed_rows, numeric_tolerance=False)
    local_failed = local.returncode != 0 or local_mismatch is not None or topology_mismatch is not None
    distributed_failed = (
        distributed.returncode != 0 or distributed_mismatch is not None or topology_mismatch is not None
    )
    if local_failed:
        first_failing_topology = "local"
    elif distributed_failed:
        first_failing_topology = "distributed"
    else:
        first_failing_topology = "none"
    first_mismatch_detail = local_mismatch or distributed_mismatch or topology_mismatch

    write_rows(failure_dir / "pylon-local.tsv", local_rows)
    write_rows(failure_dir / "pylon-distributed.tsv", distributed_rows)
    write_rows(failure_dir / "duckdb.tsv", oracle_rows)
    (failure_dir / "pylon-local.stdout").write_text(local.stdout, encoding="utf-8")
    (failure_dir / "pylon-local.stderr").write_text(local.stderr, encoding="utf-8")
    (failure_dir / "pylon-distributed.stdout").write_text(distributed.stdout, encoding="utf-8")
    (failure_dir / "pylon-distributed.stderr").write_text(distributed.stderr, encoding="utf-8")
    (failure_dir / "query.sql").write_text(sql, encoding="utf-8")

    worker_output = sorted(str(path.relative_to(log_dir)) for path in log_dir.glob("worker-*.log"))
    comparison = {
        "first_failing_topology": first_failing_topology,
        "first_mismatch": first_mismatch_detail,
        "local": {
            "exit_code": local.returncode,
            "matches_duckdb": local_mismatch is None,
            "matches_distributed": topology_mismatch is None,
            "rows": len(local_rows),
        },
        "distributed": {
            "exit_code": distributed.returncode,
            "matches_duckdb": distributed_mismatch is None,
            "matches_local": topology_mismatch is None,
            "rows": len(distributed_rows),
        },
        "duckdb": {"rows": len(oracle_rows)},
        "comparisons": {
            "local_vs_duckdb": local_mismatch,
            "distributed_vs_duckdb": distributed_mismatch,
            "local_vs_distributed": topology_mismatch,
        },
        "worker_output": worker_output,
    }
    (failure_dir / "comparison.json").write_text(
        json.dumps(comparison, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    lines = [
        f"# Q{number} failure",
        "",
        f"SQL: `{sql.strip()}`",
        f"First failing topology: {first_failing_topology}",
        f"First mismatch: {_mismatch_detail(first_mismatch_detail)}",
        "",
        "| Comparison | Result |",
        "|---|---:|",
        f"| local exit code | {local.returncode} |",
        f"| distributed exit code | {distributed.returncode} |",
        f"| local vs DuckDB | {'PASS' if local_mismatch is None else 'FAIL'} |",
        f"| distributed vs DuckDB | {'PASS' if distributed_mismatch is None else 'FAIL'} |",
        f"| local vs distributed | {'PASS' if topology_mismatch is None else 'FAIL'} |",
        f"| DuckDB rows | {len(oracle_rows)} |",
        f"| local rows | {len(local_rows)} |",
        f"| distributed rows | {len(distributed_rows)} |",
        "",
        "## Artifacts",
        "",
        "- `pylon-local.stdout` / `pylon-local.stderr`",
        "- `pylon-distributed.stdout` / `pylon-distributed.stderr`",
        "- `duckdb.tsv`",
        "- `pylon-local.tsv` / `pylon-distributed.tsv`",
        "- `comparison.json`",
        "- `query.sql`",
    ]
    if worker_output:
        lines.append("- " + ", ".join(f"`{path}`" for path in worker_output))
    (failure_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return failure_dir


def run_acceptance(
    data_dir: pathlib.Path,
    log_dir: pathlib.Path,
    runs: int,
    queries: list[int],
    benchmark_output: pathlib.Path,
) -> bool:
    failed: list[int] = []
    with tempfile.NamedTemporaryFile(prefix="pylon-m3-benchmark.", delete=False) as file:
        benchmark_path = pathlib.Path(file.name)

    def run_pylon(*arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["./target/debug/pylon", *arguments],
            text=True,
            capture_output=True,
            timeout=300,
        )

    connection = duckdb.connect()
    for table in TABLE_NAMES:
        glob = str(data_dir / table / "*.parquet").replace("'", "''")
        connection.execute(f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet('{glob}')")

    for number in queries:
        sql = QUERIES[number].sql
        local = run_pylon(sql)
        distributed = run_pylon("--remote", sql)
        local_rows = sorted(normalize_engine_rows(parse_pylon_rows(local.stdout)))
        distributed_rows = sorted(normalize_engine_rows(parse_pylon_rows(distributed.stdout)))
        oracle_rows = sorted(normalized_rows(connection.execute(sql).fetchall()))
        local_mismatch = first_mismatch(local_rows, oracle_rows, numeric_tolerance=True)
        distributed_mismatch = first_mismatch(distributed_rows, oracle_rows, numeric_tolerance=True)
        topology_mismatch = first_mismatch(local_rows, distributed_rows, numeric_tolerance=False)
        if (
            local.returncode != 0
            or distributed.returncode != 0
            or local_mismatch is not None
            or distributed_mismatch is not None
            or topology_mismatch is not None
        ):
            failed.append(number)
            write_failure_artifacts(
                log_dir,
                number,
                sql,
                local,
                distributed,
                local_rows,
                distributed_rows,
                oracle_rows,
            )
            print(f"Q{number}: FAIL")
            print(
                f"  first failing topology: {'local' if local.returncode != 0 or local_mismatch or topology_mismatch else 'distributed'}"
            )
            print(f"  first mismatch: {_mismatch_detail(local_mismatch or distributed_mismatch or topology_mismatch)}")
            print(f"  artifacts: {log_dir / 'failures' / f'Q{number}'}")
            print(f"  local exit: {local.returncode}")
            if local.stderr:
                print(f"  local error: {local.stderr.strip()}")
            print(f"  distributed exit: {distributed.returncode}")
            if distributed.stderr:
                print(f"  distributed error: {distributed.stderr.strip()}")
        else:
            print(f"Q{number}: PASS")
            if queries == list(range(1, 23)):
                for topology, prefix in (("local", ()), ("distributed", ("--remote",))):
                    values = []
                    for _ in range(runs):
                        start = time.perf_counter_ns()
                        run_pylon(*prefix, sql)
                        values.append((time.perf_counter_ns() - start) / 1_000_000)
                    with benchmark_path.open("a", encoding="utf-8") as benchmark:
                        benchmark.write("".join(f"{topology}\t{number}\t{value:.3f}\n" for value in values))

    connection.close()
    benchmark_path.replace(benchmark_output)
    if failed:
        print(f"M3 semantic acceptance failed: {', '.join(map(str, failed))}")
        return False
    return True


def run_full_checks(data_dir: pathlib.Path) -> bool:
    failed: list[str] = []
    unreachable = subprocess.run(
        ["./target/debug/pylon", "--remote", "SELECT 1"],
        text=True,
        capture_output=True,
        timeout=30,
        env={
            **os.environ,
            "PYLON_WORKERS": "127.0.0.1:1",
            "PYLON_DATA_DIR": str(data_dir),
        },
    )
    if unreachable.returncode == 0 or not unreachable.stderr.strip():
        failed.append("unreachable-worker")
        print("worker-unreachable: FAIL")
    elif "worker 127.0.0.1:1 is unreachable" not in unreachable.stderr:
        failed.append("unreachable-worker")
        print("worker-unreachable: FAIL")
    else:
        print("worker-unreachable: PASS")

    join_error = run_full_checks_pylon("SELECT n.n_name FROM nation JOIN region ON n_nationkey = r_name")
    if join_error.returncode == 0 or "cannot compare Int64 with Utf8" not in join_error.stderr:
        failed.append("join-type-error")
        print("join-type-error: FAIL")
    else:
        print("join-type-error: PASS")

    if failed:
        print(f"M3 full checks failed: {', '.join(failed)}")
        return False
    return True


def run_full_checks_pylon(sql: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["./target/debug/pylon", sql],
        text=True,
        capture_output=True,
        timeout=300,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=pathlib.Path)
    parser.add_argument("--log-dir", type=pathlib.Path)
    parser.add_argument("--runs", type=int)
    parser.add_argument("--queries", default="")
    parser.add_argument("--benchmark-output", type=pathlib.Path)
    parser.add_argument("--scale-factor", default="1")
    parser.add_argument("--validate-data-dir", action="store_true")
    arguments = parser.parse_args()
    if arguments.validate_data_dir:
        if arguments.data_dir is None:
            parser.error("--validate-data-dir requires --data-dir")
        try:
            validate_scale_factor(arguments.data_dir, arguments.scale_factor)
        except ValueError as error:
            parser.error(str(error))
        return 0
    if (
        arguments.data_dir is None
        or arguments.log_dir is None
        or arguments.runs is None
        or arguments.benchmark_output is None
    ):
        parser.error(
            "--data-dir, --log-dir, --runs, and --benchmark-output are required unless --validate-data-dir is used"
        )
    try:
        queries = parse_query_numbers(arguments.queries)
    except ValueError as error:
        parser.error(str(error))
    passed = run_acceptance(arguments.data_dir, arguments.log_dir, arguments.runs, queries, arguments.benchmark_output)
    if passed and queries == list(range(1, 23)):
        passed = run_full_checks(arguments.data_dir)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
