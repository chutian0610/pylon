#!/usr/bin/env python3
"""Generate deterministic TPC-H-shaped tables into Lakekeeper or local Parquet."""

from __future__ import annotations

import argparse
import datetime as dt
import os
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DateType,
    DecimalType,
    LongType,
    NestedField,
    StringType,
)

from tpch_queries import TABLE_NAMES

RETURN_FLAGS = ["A", "N", "R"]
ORDER_LINE_STATUSES = ["O", "F"]
PART_TYPE_BASES = ["STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"]
PART_TYPE_SUFFIXES = ["TIN", "NICKEL", "CHROME", "BRASS", "COPPER", "BRONZE", "STEEL", "PLATED"]
PHONE_COUNTRIES = ["13", "17", "18", "23", "29", "30", "31"]
TPCH_SCHEMAS: dict[str, Schema] = {}
REGIONS = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
NATIONS = [
    "ALGERIA",
    "ARGENTINA",
    "BRAZIL",
    "CANADA",
    "EGYPT",
    "ETHIOPIA",
    "FRANCE",
    "GERMANY",
    "INDIA",
    "INDONESIA",
    "IRAN",
    "IRAQ",
    "JAPAN",
    "JORDAN",
    "KENYA",
    "MOROCCO",
    "MOZAMBIQUE",
    "PERU",
    "CHINA",
    "ROMANIA",
    "SAUDI ARABIA",
    "VIETNAM",
    "RUSSIA",
    "UNITED KINGDOM",
    "UNITED STATES",
]
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
NATION_REGIONS = [
    0,
    1,
    1,
    1,
    0,
    0,
    3,
    3,
    2,
    2,
    2,
    2,
    2,
    4,
    0,
    0,
    0,
    1,
    2,
    3,
    4,
    2,
    3,
    3,
    1,
]


def build_tpch_schemas() -> dict[str, Schema]:
    return {
        "region": region_schema(),
        "nation": nation_schema(),
        "supplier": supplier_schema(),
        "customer": customer_schema(),
        "part": part_schema(),
        "partsupp": partsupp_schema(),
        "orders": orders_schema(),
        "lineitem": lineitem_schema(),
    }


CONTAINERS = ["SM BOX", "MED BOX", "LG BOX", "SM CASE", "MED CASE", "LG CASE"]
PRIORITIES = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"]
INSTRUCTIONS = ["DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"]
MODES = ["MAIL", "AIR", "BOAT", "FOB", "SHIP", "RAIL", "REG AIR", "TRUCK"]


def catalog_properties() -> dict[str, str]:
    endpoint = os.environ.get("PYLON_ICEBERG_S3_ENDPOINT")
    access_key = os.environ.get("PYLON_ICEBERG_S3_ACCESS_KEY_ID")
    secret_key = os.environ.get("PYLON_ICEBERG_S3_SECRET_ACCESS_KEY")
    if not endpoint or not access_key or not secret_key:
        raise SystemExit(
            "PYLON_ICEBERG_S3_ENDPOINT, PYLON_ICEBERG_S3_ACCESS_KEY_ID, and "
            "PYLON_ICEBERG_S3_SECRET_ACCESS_KEY must be set"
        )
    return {
        "type": "rest",
        "uri": os.environ.get("PYLON_ICEBERG_REST_URI", "http://localhost:8181/catalog"),
        "warehouse": os.environ.get("PYLON_ICEBERG_REST_WAREHOUSE", "pylon"),
        "s3.endpoint": endpoint,
        "s3.access-key-id": access_key,
        "s3.secret-access-key": secret_key,
        "s3.region": os.environ.get("PYLON_ICEBERG_S3_REGION", "us-east-1"),
        "s3.path-style-access": "true",
    }


def write_table(
    catalog,
    name: str,
    schema: Schema,
    columns: list,
    rows_per_file: int = 65536,
) -> None:
    try:
        catalog.drop_table(f"pylon.{name}")
    except Exception:
        pass
    if hasattr(catalog, "properties"):
        catalog.properties["s3.endpoint"] = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
    table = catalog.create_table(f"pylon.{name}", schema=schema)
    if hasattr(table.io, "properties"):
        table.io.properties["s3.endpoint"] = os.environ["PYLON_ICEBERG_S3_ENDPOINT"]
    arrow_schema = schema_to_pyarrow(schema, include_field_ids=False)
    total_rows = len(columns[0])
    for start in range(0, total_rows, rows_per_file):
        stop = min(start + rows_per_file, total_rows)
        table.append(
            pa.Table.from_arrays(
                [pa.array(values[start:stop], type=field.type) for field, values in zip(arrow_schema, columns)],
                schema=arrow_schema,
            )
        )
    written = table.scan().count()
    expected = total_rows
    if written != expected:
        raise SystemExit(f"{name}: expected {expected} rows, catalog returned {written}")
    print(f"{name}: {written} rows")


def region_schema() -> Schema:
    return Schema(
        NestedField(1, "r_regionkey", LongType(), required=True),
        NestedField(2, "r_name", StringType(), required=True),
        NestedField(3, "r_comment", StringType(), required=True),
    )


def nation_schema() -> Schema:
    return Schema(
        NestedField(1, "n_nationkey", LongType(), required=True),
        NestedField(2, "n_name", StringType(), required=True),
        NestedField(3, "n_regionkey", LongType(), required=True),
        NestedField(4, "n_comment", StringType(), required=True),
    )


def supplier_schema() -> Schema:
    return Schema(
        NestedField(1, "s_suppkey", LongType(), required=True),
        NestedField(2, "s_name", StringType(), required=True),
        NestedField(3, "s_address", StringType(), required=True),
        NestedField(4, "s_nationkey", LongType(), required=True),
        NestedField(5, "s_phone", StringType(), required=True),
        NestedField(6, "s_acctbal", DecimalType(12, 2), required=True),
        NestedField(7, "s_comment", StringType(), required=True),
    )


def customer_schema() -> Schema:
    return Schema(
        NestedField(1, "c_custkey", LongType(), required=True),
        NestedField(2, "c_name", StringType(), required=True),
        NestedField(3, "c_address", StringType(), required=True),
        NestedField(4, "c_nationkey", LongType(), required=True),
        NestedField(5, "c_phone", StringType(), required=True),
        NestedField(6, "c_acctbal", DecimalType(12, 2), required=True),
        NestedField(7, "c_mktsegment", StringType(), required=True),
        NestedField(8, "c_comment", StringType(), required=True),
    )


def part_schema() -> Schema:
    return Schema(
        NestedField(1, "p_partkey", LongType(), required=True),
        NestedField(2, "p_name", StringType(), required=True),
        NestedField(3, "p_mfgr", StringType(), required=True),
        NestedField(4, "p_brand", StringType(), required=True),
        NestedField(5, "p_type", StringType(), required=True),
        NestedField(6, "p_size", LongType(), required=True),
        NestedField(7, "p_container", StringType(), required=True),
        NestedField(8, "p_retailprice", DecimalType(12, 2), required=True),
        NestedField(9, "p_comment", StringType(), required=True),
    )


def partsupp_schema() -> Schema:
    return Schema(
        NestedField(1, "ps_partkey", LongType(), required=True),
        NestedField(2, "ps_suppkey", LongType(), required=True),
        NestedField(3, "ps_availqty", LongType(), required=True),
        NestedField(4, "ps_supplycost", DecimalType(12, 2), required=True),
        NestedField(5, "ps_comment", StringType(), required=True),
    )


def orders_schema() -> Schema:
    return Schema(
        NestedField(1, "o_orderkey", LongType(), required=True),
        NestedField(2, "o_custkey", LongType(), required=True),
        NestedField(3, "o_orderstatus", StringType(), required=True),
        NestedField(4, "o_totalprice", DecimalType(12, 2), required=True),
        NestedField(5, "o_orderdate", DateType(), required=True),
        NestedField(6, "o_orderpriority", StringType(), required=True),
        NestedField(7, "o_clerk", StringType(), required=True),
        NestedField(8, "o_shippriority", LongType(), required=True),
        NestedField(9, "o_comment", StringType(), required=True),
    )


def lineitem_schema() -> Schema:
    return Schema(
        NestedField(1, "l_orderkey", LongType(), required=True),
        NestedField(2, "l_partkey", LongType(), required=True),
        NestedField(3, "l_suppkey", LongType(), required=True),
        NestedField(4, "l_linenumber", LongType(), required=True),
        NestedField(5, "l_quantity", DecimalType(12, 2), required=True),
        NestedField(6, "l_extendedprice", DecimalType(12, 2), required=True),
        NestedField(7, "l_discount", DecimalType(12, 2), required=True),
        NestedField(8, "l_tax", DecimalType(12, 2), required=True),
        NestedField(9, "l_returnflag", StringType(), required=True),
        NestedField(10, "l_linestatus", StringType(), required=True),
        NestedField(11, "l_shipdate", DateType(), required=True),
        NestedField(12, "l_commitdate", DateType(), required=True),
        NestedField(13, "l_receiptdate", DateType(), required=True),
        NestedField(14, "l_shipinstruct", StringType(), required=True),
        NestedField(15, "l_shipmode", StringType(), required=True),
        NestedField(16, "l_comment", StringType(), required=True),
    )


TPCH_SCHEMAS.update(build_tpch_schemas())


def generate(scale_factor: float) -> dict[str, list]:
    ship_base = dt.date(1992, 1, 1)
    region_keys = list(range(5))
    nation_keys = list(range(25))
    supplier_rows = int(10_000 * scale_factor)
    customer_rows = int(150_000 * scale_factor)
    part_rows = int(600_000 * scale_factor)
    partsupp_rows = int(800_000 * scale_factor)
    order_rows = int(1_500_000 * scale_factor)
    lineitem_rows = int(600_000 * scale_factor)

    supplier_keys = list(range(1, supplier_rows + 1))
    customer_keys = list(range(1, customer_rows + 1))
    part_keys = list(range(part_rows))
    partsupp_part_keys = [index if index < part_rows else index % part_rows for index in range(partsupp_rows)]
    partsupp_supp_keys = [
        (((index % part_rows) * 4 + (index // part_rows) % 4) % supplier_rows) + 1 for index in range(partsupp_rows)
    ]
    lineitem_part_keys = [(index * 7) % part_rows for index in range(lineitem_rows)]
    lineitem_supp_keys = [(((lineitem_part_keys[index]) * 4) % supplier_rows) + 1 for index in range(lineitem_rows)]
    lineitem_order_keys = [(index // 4) + 1 for index in range(lineitem_rows)]
    order_keys = list(range(1, order_rows + 1))

    tables = {
        "region": [
            region_keys,
            [REGIONS[index] for index in region_keys],
            [f"region comment {index}" for index in region_keys],
        ],
        "nation": [
            nation_keys,
            [NATIONS[index] for index in nation_keys],
            [NATION_REGIONS[index] for index in nation_keys],
            [f"nation comment {index}" for index in nation_keys],
        ],
        "supplier": [
            supplier_keys,
            [f"Supplier#{key:09d}" for key in supplier_keys],
            [f"supplier address {key}" for key in supplier_keys],
            [(key - 1) % 25 for key in supplier_keys],
            [f"11-{(key % 100):02d}-{(key // 100) % 10000:04d}" for key in supplier_keys],
            [Decimal((key % 2000) + 100) for key in supplier_keys],
            [
                "Customer Complaints are recorded" if key % 101 == 0 else f"supplier comments {key % 97}"
                for key in supplier_keys
            ],
        ],
        "customer": [
            customer_keys,
            [f"Customer#{key:09d}" for key in customer_keys],
            [f"customer address {key}" for key in customer_keys],
            [(key - 1) % 25 for key in customer_keys],
            [
                f"{PHONE_COUNTRIES[key % len(PHONE_COUNTRIES)]}-{(key % 100):02d}-{(key // 100) % 10000:04d}"
                for key in customer_keys
            ],
            [Decimal((key % 5000) + 10) for key in customer_keys],
            [SEGMENTS[key % len(SEGMENTS)] for key in customer_keys],
            [f"customer comments {key % 101}" for key in customer_keys],
        ],
        "part": [
            part_keys,
            [
                "green" if index % 19 == 0 else "forest" if index % 23 == 0 else f"part {index} tan"
                for index in part_keys
            ],
            [f"Manufacturer#{index % 5 + 1}" for index in part_keys],
            [f"Brand#{index % 5 + 1}{(index // 5) % 5 + 1}" for index in part_keys],
            [
                f"{PART_TYPE_BASES[index % len(PART_TYPE_BASES)]} "
                "ANODIZED "
                f"{PART_TYPE_SUFFIXES[(index // 2) % len(PART_TYPE_SUFFIXES)]}"
                for index in part_keys
            ],
            [1 + (index % 50) for index in part_keys],
            [CONTAINERS[index % len(CONTAINERS)] for index in part_keys],
            [Decimal(900 + (index % 100)) for index in part_keys],
            [f"part comments {index % 103}" for index in part_keys],
        ],
        "partsupp": [
            partsupp_part_keys,
            partsupp_supp_keys,
            [100 + (index % 5000) for index in range(partsupp_rows)],
            [Decimal(100 + (index % 900)) for index in range(partsupp_rows)],
            [f"partsupp comments {index % 107}" for index in range(partsupp_rows)],
        ],
        "orders": [
            order_keys,
            [((key * 44) % customer_rows) + 1 for key in order_keys],
            [ORDER_LINE_STATUSES[key % len(ORDER_LINE_STATUSES)] for key in order_keys],
            [Decimal(1000 + (key % 100000)) for key in order_keys],
            [ship_base + dt.timedelta(days=key % 2500) for key in order_keys],
            [PRIORITIES[key % len(PRIORITIES)] for key in order_keys],
            [f"Clerk#{key:09d}" for key in order_keys],
            [0 for _ in order_keys],
            [f"orders comments {key % 109}" for key in order_keys],
        ],
        "lineitem": [
            lineitem_order_keys,
            lineitem_part_keys,
            lineitem_supp_keys,
            [index % 4 + 1 for index in range(lineitem_rows)],
            [Decimal(90) if index < 1000 else Decimal(1 + (index % 50)) for index in range(lineitem_rows)],
            [Decimal((index % 100) + 1) * Decimal("100") for index in range(lineitem_rows)],
            [Decimal(index % 5) * Decimal("0.01") for index in range(lineitem_rows)],
            [Decimal(index % 5) * Decimal("0.01") for index in range(lineitem_rows)],
            [RETURN_FLAGS[index % len(RETURN_FLAGS)] for index in range(lineitem_rows)],
            [ORDER_LINE_STATUSES[index % len(ORDER_LINE_STATUSES)] for index in range(lineitem_rows)],
            [ship_base + dt.timedelta(days=index % 2500) for index in range(lineitem_rows)],
            [ship_base + dt.timedelta(days=(index + 5) % 2500) for index in range(lineitem_rows)],
            [
                ship_base + dt.timedelta(days=(index + 6) % 2500)
                if index % 4 == 0
                else ship_base + dt.timedelta(days=(index + 1) % 2500)
                for index in range(lineitem_rows)
            ],
            [INSTRUCTIONS[index % len(INSTRUCTIONS)] for index in range(lineitem_rows)],
            [MODES[index % len(MODES)] for index in range(lineitem_rows)],
            [f"lineitem comments {index % 113}" for index in range(lineitem_rows)],
        ],
    }
    return tables


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, default=1)
    parser.add_argument(
        "--parquet-output",
        help="write deterministic tables as local Parquet instead of Iceberg",
    )
    parser.add_argument("--files", type=int, default=4, help="Parquet files per table")
    args = parser.parse_args()
    tables = generate(args.scale_factor)
    schemas = {
        "region": region_schema(),
        "nation": nation_schema(),
        "supplier": supplier_schema(),
        "customer": customer_schema(),
        "part": part_schema(),
        "partsupp": partsupp_schema(),
        "orders": orders_schema(),
        "lineitem": lineitem_schema(),
    }
    if args.parquet_output:
        output = Path(args.parquet_output)
        output.mkdir(parents=True, exist_ok=True)
        for name in TABLE_NAMES:
            arrow_schema = pa.schema(
                [
                    pa.field(
                        field.name,
                        pa.utf8() if field.type == pa.large_utf8() else field.type,
                        nullable=field.nullable,
                    )
                    for field in schema_to_pyarrow(schemas[name], include_field_ids=False)
                ]
            )
            table_dir = output / name
            table_dir.mkdir(parents=True, exist_ok=True)
            total_rows = len(tables[name][0])
            rows_per_file = (total_rows + args.files - 1) // args.files
            written = 0
            for file_index in range(args.files):
                start = file_index * rows_per_file
                stop = min(start + rows_per_file, total_rows)
                table = pa.Table.from_arrays(
                    [
                        pa.array(values[start:stop], type=field.type)
                        for field, values in zip(arrow_schema, tables[name])
                    ],
                    schema=arrow_schema,
                )
                pq.write_table(table, table_dir / f"part-{file_index}.parquet")
                written += table.num_rows
            print(f"{name}: {written} rows across {args.files} files")
        return
    catalog = load_catalog("pylon", **catalog_properties())
    try:
        catalog.create_namespace("pylon")
    except Exception:
        pass
    for name in TABLE_NAMES:
        write_table(catalog, name, schemas[name], tables[name])


if __name__ == "__main__":
    main()
