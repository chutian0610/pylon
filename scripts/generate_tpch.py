#!/usr/bin/env python3
"""Generate deterministic TPC-H SF1 lineitem and part tables into Lakekeeper."""

from __future__ import annotations

import argparse
import datetime as dt
import os
from decimal import Decimal

import pyarrow as pa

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


PART_TYPES = ["STANDARD ANODIZED", "PROMO BURNISHED", "ECONOMY BRUSHED"]
RETURN_FLAGS = ["A", "N", "R"]
LINE_STATUSES = ["O", "F"]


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
    rows_per_file: int = 8192,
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
                [
                    pa.array(values[start:stop], type=field.type)
                    for field, values in zip(arrow_schema, columns)
                ],
                schema=arrow_schema,
            )
        )
    written = table.scan().count()
    expected = total_rows
    if written != expected:
        raise SystemExit(f"{name}: expected {expected} rows, catalog returned {written}")
    print(f"{name}: {written} rows")


def part_schema() -> Schema:
    return Schema(
        NestedField(1, "p_partkey", LongType(), required=True),
        NestedField(2, "p_size", LongType(), required=True),
        NestedField(3, "p_type", StringType(), required=True),
    )


def lineitem_schema() -> Schema:
    return Schema(
        NestedField(1, "l_orderkey", LongType(), required=True),
        NestedField(2, "l_partkey", LongType(), required=True),
        NestedField(3, "l_quantity", DecimalType(12, 2), required=True),
        NestedField(4, "l_extendedprice", DecimalType(12, 2), required=True),
        NestedField(5, "l_discount", DecimalType(12, 2), required=True),
        NestedField(6, "l_tax", DecimalType(12, 2), required=True),
        NestedField(7, "l_returnflag", StringType(), required=True),
        NestedField(8, "l_linestatus", StringType(), required=True),
        NestedField(9, "l_shipdate", DateType(), required=True),
    )


def generate(scale_factor: int):
    rows = 600_000 * scale_factor
    ship_base = dt.date(1992, 1, 1)
    part_keys = list(range(rows))
    part_sizes = [1 + (index % 50) for index in range(rows)]
    part_types = [PART_TYPES[index % len(PART_TYPES)] for index in range(rows)]
    order_keys = [(index // 4) + 1 for index in range(rows)]
    part_keys_for_lineitem = [(index * 7) % rows for index in range(rows)]
    quantities = [Decimal(1 + (index % 50)) for index in range(rows)]
    prices = [Decimal((index % 100) + 1) * Decimal("100") for index in range(rows)]
    discounts = [Decimal(index % 5) * Decimal("0.01") for index in range(rows)]
    taxes = [Decimal(index % 5) * Decimal("0.01") for index in range(rows)]
    return_flags = [RETURN_FLAGS[index % len(RETURN_FLAGS)] for index in range(rows)]
    line_statuses = [LINE_STATUSES[index % len(LINE_STATUSES)] for index in range(rows)]
    ship_dates = [ship_base + dt.timedelta(days=index % 2500) for index in range(rows)]
    return part_keys, part_sizes, part_types, order_keys, part_keys_for_lineitem, quantities, prices, discounts, taxes, return_flags, line_statuses, ship_dates


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=int, default=1)
    args = parser.parse_args()
    catalog = load_catalog("pylon", **catalog_properties())
    try:
        catalog.create_namespace("pylon")
    except Exception:
        pass
    (
        part_keys,
        part_sizes,
        part_types,
        order_keys,
        part_keys_for_lineitem,
        quantities,
        prices,
        discounts,
        taxes,
        return_flags,
        line_statuses,
        ship_dates,
    ) = generate(args.scale_factor)
    write_table(catalog, "part", part_schema(), [part_keys, part_sizes, part_types])
    write_table(
        catalog,
        "lineitem",
        lineitem_schema(),
        [
            order_keys,
            part_keys_for_lineitem,
            quantities,
            prices,
            discounts,
            taxes,
            return_flags,
            line_statuses,
            ship_dates,
        ],
    )


if __name__ == "__main__":
    main()
