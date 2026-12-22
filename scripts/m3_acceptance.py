#!/usr/bin/env python3
"""Run the semantic portion of M3 distributed TPC-H acceptance."""

from __future__ import annotations

import argparse
import csv
import json
import os
import pathlib
import shlex
import subprocess
import tempfile
import time
from dataclasses import dataclass
from decimal import Decimal

from tpch_queries import QUERIES, TABLE_NAMES

FULL_QUERY_NUMBERS = tuple(sorted(QUERIES))


def is_full_acceptance(queries: list[int]) -> bool:
    return tuple(queries) == FULL_QUERY_NUMBERS


def parse_query_numbers(value: str) -> list[int]:
    values = value.strip()
    if not values:
        return list(FULL_QUERY_NUMBERS)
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


@dataclass(frozen=True)
class TopologyResult:
    process: subprocess.CompletedProcess[str]
    rows: list[list[str]]

    @classmethod
    def from_process(cls, process: subprocess.CompletedProcess[str]) -> TopologyResult:
        from duckdb_oracle import normalize_engine_rows, parse_pylon_rows

        return cls(process, sorted(normalize_engine_rows(parse_pylon_rows(process.stdout))))


@dataclass(frozen=True)
class QueryComparison:
    local: TopologyResult
    distributed: TopologyResult
    oracle_rows: list[list[str]]
    local_mismatch: dict[str, str | int] | None
    distributed_mismatch: dict[str, str | int] | None
    topology_mismatch: dict[str, str | int] | None

    @classmethod
    def build(
        cls,
        local: TopologyResult,
        distributed: TopologyResult,
        oracle_rows: list[list[str]],
    ) -> QueryComparison:
        return cls(
            local,
            distributed,
            oracle_rows,
            first_mismatch(local.rows, oracle_rows, numeric_tolerance=True),
            first_mismatch(distributed.rows, oracle_rows, numeric_tolerance=True),
            first_mismatch(local.rows, distributed.rows, numeric_tolerance=False),
        )

    @property
    def failed(self) -> bool:
        return (
            self.local.process.returncode != 0
            or self.distributed.process.returncode != 0
            or self.local_mismatch is not None
            or self.distributed_mismatch is not None
            or self.topology_mismatch is not None
        )

    @property
    def first_failing_topology(self) -> str:
        local_failed = (
            self.local.process.returncode != 0 or self.local_mismatch is not None or self.topology_mismatch is not None
        )
        distributed_failed = (
            self.distributed.process.returncode != 0
            or self.distributed_mismatch is not None
            or self.topology_mismatch is not None
        )
        if local_failed:
            return "local"
        if distributed_failed:
            return "distributed"
        return "none"

    @property
    def first_reported_mismatch(self) -> dict[str, str | int] | None:
        return self.local_mismatch or self.distributed_mismatch or self.topology_mismatch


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
    comparison: QueryComparison,
) -> pathlib.Path:
    failure_dir = log_dir / "failures" / f"Q{number}"
    failure_dir.mkdir(parents=True, exist_ok=True)
    first_failing_topology = comparison.first_failing_topology
    first_mismatch_detail = comparison.first_reported_mismatch

    write_rows(failure_dir / "pylon-local.tsv", comparison.local.rows)
    write_rows(failure_dir / "pylon-distributed.tsv", comparison.distributed.rows)
    write_rows(failure_dir / "duckdb.tsv", comparison.oracle_rows)
    (failure_dir / "pylon-local.stdout").write_text(comparison.local.process.stdout, encoding="utf-8")
    (failure_dir / "pylon-local.stderr").write_text(comparison.local.process.stderr, encoding="utf-8")
    (failure_dir / "pylon-distributed.stdout").write_text(comparison.distributed.process.stdout, encoding="utf-8")
    (failure_dir / "pylon-distributed.stderr").write_text(comparison.distributed.process.stderr, encoding="utf-8")
    (failure_dir / "query.sql").write_text(sql, encoding="utf-8")

    worker_output = sorted(str(path.relative_to(log_dir)) for path in log_dir.glob("worker-*.log"))
    comparison_json = {
        "first_failing_topology": first_failing_topology,
        "first_mismatch": first_mismatch_detail,
        "local": {
            "exit_code": comparison.local.process.returncode,
            "matches_duckdb": comparison.local_mismatch is None,
            "matches_distributed": comparison.topology_mismatch is None,
            "rows": len(comparison.local.rows),
        },
        "distributed": {
            "exit_code": comparison.distributed.process.returncode,
            "matches_duckdb": comparison.distributed_mismatch is None,
            "matches_local": comparison.topology_mismatch is None,
            "rows": len(comparison.distributed.rows),
        },
        "duckdb": {"rows": len(comparison.oracle_rows)},
        "comparisons": {
            "local_vs_duckdb": comparison.local_mismatch,
            "distributed_vs_duckdb": comparison.distributed_mismatch,
            "local_vs_distributed": comparison.topology_mismatch,
        },
        "worker_output": worker_output,
    }
    (failure_dir / "comparison.json").write_text(
        json.dumps(comparison_json, ensure_ascii=False, indent=2) + "\n",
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
        f"| local exit code | {comparison.local.process.returncode} |",
        f"| distributed exit code | {comparison.distributed.process.returncode} |",
        f"| local vs DuckDB | {'PASS' if comparison.local_mismatch is None else 'FAIL'} |",
        f"| distributed vs DuckDB | {'PASS' if comparison.distributed_mismatch is None else 'FAIL'} |",
        f"| local vs distributed | {'PASS' if comparison.topology_mismatch is None else 'FAIL'} |",
        f"| DuckDB rows | {len(comparison.oracle_rows)} |",
        f"| local rows | {len(comparison.local.rows)} |",
        f"| distributed rows | {len(comparison.distributed.rows)} |",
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


def write_process_failure_artifacts(
    log_dir: pathlib.Path,
    check_name: str,
    process: subprocess.CompletedProcess[str],
) -> pathlib.Path:
    failure_dir = log_dir / "failures" / check_name
    failure_dir.mkdir(parents=True, exist_ok=True)
    command = shlex.join(process.args)
    (failure_dir / "pylon.stdout").write_text(process.stdout, encoding="utf-8")
    (failure_dir / "pylon.stderr").write_text(process.stderr, encoding="utf-8")
    (failure_dir / "command.txt").write_text(command + "\n", encoding="utf-8")
    worker_output = sorted(str(path.relative_to(log_dir)) for path in log_dir.glob("worker-*.log"))
    details = {
        "exit_code": process.returncode,
        "command": command,
        "worker_output": worker_output,
    }
    (failure_dir / "details.json").write_text(
        json.dumps(details, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    summary = "\n".join(
        [
            f"# {check_name} failure",
            "",
            f"Command: `{command}`",
            f"Exit code: {process.returncode}",
            "",
            "## Artifacts",
            "",
            "- `pylon.stdout` / `pylon.stderr`",
            "- `command.txt`",
            "- `details.json`",
        ]
    )
    if worker_output:
        summary += "\n- " + ", ".join(f"`{path}`" for path in worker_output)
    (failure_dir / "summary.md").write_text(summary + "\n", encoding="utf-8")
    return failure_dir


def run_acceptance(
    data_dir: pathlib.Path,
    log_dir: pathlib.Path,
    runs: int,
    queries: list[int],
    benchmark_output: pathlib.Path,
) -> bool:
    import duckdb

    from duckdb_oracle import normalized_rows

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
        oracle_rows = sorted(normalized_rows(connection.execute(sql).fetchall()))
        comparison = QueryComparison.build(
            TopologyResult.from_process(run_pylon(sql)),
            TopologyResult.from_process(run_pylon("--remote", sql)),
            oracle_rows,
        )
        if comparison.failed:
            failed.append(number)
            write_failure_artifacts(log_dir, number, sql, comparison)
            print(f"Q{number}: FAIL")
            print(f"  first failing topology: {comparison.first_failing_topology}")
            print(f"  first mismatch: {_mismatch_detail(comparison.first_reported_mismatch)}")
            print(f"  artifacts: {log_dir / 'failures' / f'Q{number}'}")
            print(f"  local exit: {comparison.local.process.returncode}")
            if comparison.local.process.stderr:
                print(f"  local error: {comparison.local.process.stderr.strip()}")
            print(f"  distributed exit: {comparison.distributed.process.returncode}")
            if comparison.distributed.process.stderr:
                print(f"  distributed error: {comparison.distributed.process.stderr.strip()}")
        else:
            print(f"Q{number}: PASS")
            if is_full_acceptance(queries):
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


def run_full_checks(data_dir: pathlib.Path, log_dir: pathlib.Path) -> bool:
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
    unreachable_passed = (
        unreachable.returncode != 0
        and bool(unreachable.stderr.strip())
        and "worker 127.0.0.1:1 is unreachable" in unreachable.stderr
    )
    if not unreachable_passed:
        failed.append("unreachable-worker")
        write_process_failure_artifacts(log_dir, "worker-unreachable", unreachable)
        print("worker-unreachable: FAIL")
    else:
        print("worker-unreachable: PASS")

    join_error = run_full_checks_pylon("SELECT n.n_name FROM nation JOIN region ON n_nationkey = r_name")
    join_error_passed = join_error.returncode != 0 and "cannot compare Int64 with Utf8" in join_error.stderr
    if not join_error_passed:
        failed.append("join-type-error")
        write_process_failure_artifacts(log_dir, "join-type-error", join_error)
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
    parser.add_argument("--print-query-selection", action="store_true")
    arguments = parser.parse_args()
    if arguments.validate_data_dir:
        if arguments.data_dir is None:
            parser.error("--validate-data-dir requires --data-dir")
        try:
            validate_scale_factor(arguments.data_dir, arguments.scale_factor)
        except ValueError as error:
            parser.error(str(error))
        return 0
    if arguments.print_query_selection:
        try:
            queries = parse_query_numbers(arguments.queries)
        except ValueError as error:
            parser.error(str(error))
        print("\n".join(str(number) for number in queries))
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
    if passed and is_full_acceptance(queries):
        passed = run_full_checks(arguments.data_dir, arguments.log_dir)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
