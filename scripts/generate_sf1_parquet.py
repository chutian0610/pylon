#!/usr/bin/env python3
"""Generate a deterministic TPC-H SF1-shaped lineitem table as Parquet files.

Produces `lineitem/` in the output directory with `scale_factor * 6_000_000` rows,
split across `files` Parquet files. This is a simplified TPC-H-shaped fixture for
M2 acceptance: it covers the aggregate columns used in acceptance queries but is
not TPC-H certified.
"""

from __future__ import annotations

import argparse
import datetime as dt
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

RETURN_FLAGS = ["A", "N", "R"]
LINE_STATUSES = ["O", "F"]
SHIP_MODES = [
    "AIR",
    "BOAT",
    "FOB",
    "MAIL",
    "RAIL",
    "REG AIR",
    "SHIP",
    "TRUCK",
]

BASE_DATE = dt.date(1992, 1, 1)


def stable_value(seed: int, modulo: int) -> int:
    state = (seed * 6_364_136_223_846_793_005 + 1_442_695_040_888_963_407) & (
        (1 << 64) - 1
    )
    return (state >> 16) % modulo


def generate_rows(start: int, count: int):
    for index in range(start, start + count):
        quantity = Decimal(stable_value(index, 50) + 1)
        extendedprice = quantity * Decimal(stable_value(index * 2, 100_000) + 90_000) / 100
        discount = Decimal(stable_value(index * 3, 11)) / 100
        tax = Decimal(stable_value(index * 4, 9)) / 100
        ship_date = BASE_DATE + dt.timedelta(days=stable_value(index * 5, 2_500))
        commit_date = ship_date + dt.timedelta(days=stable_value(index * 6, 90))
        receipt_date = commit_date + dt.timedelta(days=stable_value(index * 7, 40))
        yield {
            "l_orderkey": index // 4 + 1,
            "l_partkey": stable_value(index * 8, 200_000) + 1,
            "l_suppkey": stable_value(index * 9, 10_000) + 1,
            "l_linenumber": index % 7 + 1,
            "l_quantity": quantity,
            "l_extendedprice": extendedprice,
            "l_discount": discount,
            "l_tax": tax,
            "l_returnflag": RETURN_FLAGS[stable_value(index * 10, 3)],
            "l_linestatus": LINE_STATUSES[stable_value(index * 11, 2)],
            "l_shipdate": ship_date,
            "l_commitdate": commit_date,
            "l_receiptdate": receipt_date,
            "l_shipinstruct": "DELIVER IN PERSON",
            "l_shipmode": SHIP_MODES[stable_value(index * 12, len(SHIP_MODES))],
            "l_comment": f"comment {index}",
        }


def schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("l_orderkey", pa.int64(), nullable=False),
            pa.field("l_partkey", pa.int64(), nullable=False),
            pa.field("l_suppkey", pa.int64(), nullable=False),
            pa.field("l_linenumber", pa.int64(), nullable=False),
            pa.field("l_quantity", pa.decimal128(12, 2), nullable=False),
            pa.field("l_extendedprice", pa.decimal128(15, 2), nullable=False),
            pa.field("l_discount", pa.decimal128(12, 2), nullable=False),
            pa.field("l_tax", pa.decimal128(12, 2), nullable=False),
            pa.field("l_returnflag", pa.string(), nullable=False),
            pa.field("l_linestatus", pa.string(), nullable=False),
            pa.field("l_shipdate", pa.date32(), nullable=False),
            pa.field("l_commitdate", pa.date32(), nullable=False),
            pa.field("l_receiptdate", pa.date32(), nullable=False),
            pa.field("l_shipinstruct", pa.string(), nullable=False),
            pa.field("l_shipmode", pa.string(), nullable=False),
            pa.field("l_comment", pa.string(), nullable=False),
        ]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, help="output root directory")
    parser.add_argument("--scale-factor", type=float, default=1.0)
    parser.add_argument("--files", type=int, default=2)
    args = parser.parse_args()

    total_rows = int(args.scale_factor * 6_000_000)
    rows_per_file = total_rows // args.files
    output = Path(args.output) / "lineitem"
    output.mkdir(parents=True, exist_ok=True)
    arrow_schema = schema()
    for file_index in range(args.files):
        start = file_index * rows_per_file
        count = rows_per_file if file_index < args.files - 1 else total_rows - start
        columns = {name: [] for name in arrow_schema.names}
        for row in generate_rows(start, count):
            for name, value in row.items():
                columns[name].append(value)
        arrays = [pa.array(columns[name], type=field.type) for name, field in zip(arrow_schema.names, arrow_schema)]
        table = pa.table(arrays, schema=arrow_schema)
        pq.write_table(table, output / f"part-{file_index}.parquet")
    print(f"Generated {total_rows} rows across {args.files} files in {output}")


if __name__ == "__main__":
    main()
