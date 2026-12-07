#!/usr/bin/env python3
"""Run TPC-H checks through Pylon and DuckDB against the same Iceberg Parquet files."""

from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
from decimal import Decimal

import duckdb


QUERIES = {
    "q1": """
SELECT l_returnflag, l_linestatus,
       SUM(l_quantity), SUM(l_extendedprice),
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)),
       AVG(l_quantity), COUNT(*)
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus
""",
    "q6": """
SELECT SUM(l_extendedprice * l_discount)
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1995-01-01'
  AND l_discount BETWEEN 0.04 AND 0.06
  AND l_quantity < 24.00
""",
}

PYLON_ENV = {
    "PYLON_ICEBERG_REST_URI": os.environ.get("PYLON_ICEBERG_REST_URI", "http://localhost:8181/catalog"),
    "PYLON_ICEBERG_REST_WAREHOUSE": os.environ.get("PYLON_ICEBERG_REST_WAREHOUSE", "pylon"),
    "PYLON_ICEBERG_S3_ENDPOINT": os.environ.get("PYLON_ICEBERG_S3_ENDPOINT", "http://127.0.0.1:9000"),
    "PYLON_ICEBERG_S3_ACCESS_KEY_ID": os.environ.get("PYLON_ICEBERG_S3_ACCESS_KEY_ID", "pylon"),
    "PYLON_ICEBERG_S3_SECRET_ACCESS_KEY": os.environ.get("PYLON_ICEBERG_S3_SECRET_ACCESS_KEY", "pylon-secret"),
    "PYLON_ICEBERG_S3_REGION": os.environ.get("PYLON_ICEBERG_S3_REGION", "us-east-1"),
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", choices=sorted(QUERIES), action="append")
    parser.add_argument("--sql", action="append", default=[])
    args = parser.parse_args()
    catalog = iceberg_catalog()
    table = catalog.load_table("pylon.lineitem")
    if hasattr(table.io, "properties"):
        table.io.properties["s3.endpoint"] = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
    endpoint = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
    access_key = os.environ["PYLON_ICEBERG_S3_ACCESS_KEY_ID"]
    secret_key = os.environ["PYLON_ICEBERG_S3_SECRET_ACCESS_KEY"]
    connection = configure_duckdb(endpoint, access_key, secret_key)
    files = [f"'{path}'" for path in parquet_uris(table)]
    connection.execute(
        "CREATE OR REPLACE VIEW lineitem AS "
        f"SELECT * FROM read_parquet([{', '.join(files)}])"
    )
    if args.sql:
        for sql in args.sql:
            result = normalized_rows(connection.execute(sql).fetchall())
            print(f"sql: {result}")
        return

    selected = args.query or list(QUERIES)
    failures = []
    for name in selected:
        sql = QUERIES[name]
        oracle = normalized_rows(connection.execute(sql).fetchall())
        engine = run_pylon(sql)
        engine = normalize_engine_rows(engine)
        status = "PASS" if compare_rows(sorted(engine), sorted(oracle)) else "FAIL"
        if status == "FAIL":
            failures.append(name)
        print(f"{name}: {status}")
        print(f"  pylon={engine}")
        print(f"  duckdb={oracle}")
    if failures:
        raise SystemExit(f"failed queries: {', '.join(failures)}")


if __name__ == "__main__":
    main()
