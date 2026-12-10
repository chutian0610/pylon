#!/usr/bin/env python3
"""Canonical TPC-H Q1-Q22 SQL and Pylon language-capability metadata."""

from __future__ import annotations

from dataclasses import dataclass

from enum import StrEnum


class Capability(StrEnum):
    SUPPORTED = "pylon-supported"
    PARTIAL = "pylon-partial"
    UNSUPPORTED = "pylon-unsupported"


SUPPORTED = Capability.SUPPORTED
PARTIAL = Capability.PARTIAL
UNSUPPORTED = Capability.UNSUPPORTED

TABLE_NAMES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)


@dataclass(frozen=True)
class TpcHQuery:
    description: str
    sql: str
    pylon_capability: Capability
    unsupported_features: tuple[str, ...]


# Capability labels are intentionally static oracle-side metadata: "partial" means
# the query is a useful candidate once a limited surface is added, while "unsupported"
# identifies constructs that Pylon's current language boundary does not accept.
QUERIES: dict[int, TpcHQuery] = {
    1: TpcHQuery(
        "pricing summary report",
        """
SELECT l_returnflag, l_linestatus,
       SUM(l_quantity),
       SUM(l_extendedprice),
       SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)),
       AVG(l_quantity),
       AVG(l_extendedprice),
       AVG(l_discount),
       COUNT(*)
FROM lineitem
WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus
""",
        SUPPORTED,
        (),
    ),
    2: TpcHQuery(
        "minimum cost supplier",
        """
SELECT s_acctbal, s_name, n_name, p_partkey,
       p_mfgr, s_address, s_phone, s_comment
FROM part, supplier, partsupp, nation, region
WHERE p_partkey = ps_partkey
  AND s_suppkey = ps_suppkey
  AND p_size = 15
  AND p_type LIKE '%BRASS'
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'EUROPE'
  AND ps_supplycost = (
      SELECT MIN(ps_supplycost)
      FROM partsupp, supplier, nation, region
      WHERE p_partkey = ps_partkey
        AND s_suppkey = ps_suppkey
        AND p_partkey = ps_partkey
        AND s_nationkey = n_nationkey
        AND n_regionkey = r_regionkey
        AND r_name = 'EUROPE'
  )
ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
LIMIT 100
""",
        UNSUPPORTED,
        ("comma JOIN", "scalar subquery"),
    ),
    3: TpcHQuery(
        "shipping priority",
        """
SELECT l_orderkey,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       o_orderdate,
       o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < DATE '1995-03-15'
  AND l_shipdate > DATE '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate
LIMIT 10
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    4: TpcHQuery(
        "order priority checking",
        """
SELECT o_orderpriority,
       COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= DATE '1993-07-01'
  AND o_orderdate < DATE '1993-10-01'
  AND EXISTS (
      SELECT *
      FROM lineitem
      WHERE l_orderkey = o_orderkey
        AND l_commitdate < l_receiptdate
  )
GROUP BY o_orderpriority
ORDER BY o_orderpriority
""",
        UNSUPPORTED,
        ("column aliases", "correlated EXISTS"),
    ),
    5: TpcHQuery(
        "local supplier volume",
        """
SELECT n_name,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND l_suppkey = s_suppkey
  AND c_nationkey = s_nationkey
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= DATE '1994-01-01'
  AND o_orderdate < DATE '1995-01-01'
GROUP BY n_name
ORDER BY revenue DESC
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    6: TpcHQuery(
        "forecasting revenue change",
        """
SELECT SUM(l_extendedprice * l_discount)
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1995-01-01'
  AND l_discount BETWEEN 0.04 AND 0.06
  AND l_quantity < 24.00
""",
        SUPPORTED,
        (),
    ),
    7: TpcHQuery(
        "volume shipping",
        """
SELECT supp_nation, cust_nation, l_year,
       SUM(l_extendedprice * (1 - l_discount)) AS volume
FROM (
    SELECT n1.n_name AS supp_nation,
           n2.n_name AS cust_nation,
           EXTRACT(year FROM l_shipdate) AS l_year,
           l_extendedprice,
           l_discount
    FROM supplier, lineitem, orders, customer, nation n1, nation n2
    WHERE s_suppkey = l_suppkey
      AND o_orderkey = l_orderkey
      AND c_custkey = o_custkey
      AND s_nationkey = n1.n_nationkey
      AND c_nationkey = n2.n_nationkey
      AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
           OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
      AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
) shipping
GROUP BY supp_nation, cust_nation, l_year
ORDER BY supp_nation, cust_nation, l_year
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "FROM subquery", "EXTRACT"),
    ),
    8: TpcHQuery(
        "national market share",
        """
SELECT o_year,
       SUM(CASE WHEN nation = 'BRAZIL'
                THEN volume
                ELSE 0 END) / SUM(volume) AS mkt_share
FROM (
    SELECT EXTRACT(year FROM o_orderdate) AS o_year,
           l_extendedprice * (1 - l_discount) AS volume,
           n_name AS nation
    FROM part, supplier, lineitem, orders, customer, nation, region
    WHERE p_partkey = l_partkey
      AND s_suppkey = l_suppkey
      AND l_orderkey = o_orderkey
      AND o_custkey = c_custkey
      AND c_nationkey = n_nationkey
      AND n_regionkey = r_regionkey
      AND r_name = 'AMERICA'
      AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
      AND p_type = 'ECONOMY ANODIZED STEEL'
) all_nations
GROUP BY o_year
ORDER BY o_year
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "FROM subquery", "EXTRACT"),
    ),
    9: TpcHQuery(
        "product type profit measure",
        """
SELECT nation, o_year,
       SUM(amount) AS sum_profit
FROM (
    SELECT n_name AS nation,
           EXTRACT(year FROM o_orderdate) AS o_year,
           l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
    FROM part, supplier, lineitem, partsupp, orders, nation
    WHERE s_suppkey = l_suppkey
      AND ps_suppkey = l_suppkey
      AND ps_partkey = l_partkey
      AND p_partkey = l_partkey
      AND o_orderkey = l_orderkey
      AND s_nationkey = n_nationkey
      AND p_name LIKE '%green%'
) profit
GROUP BY nation, o_year
ORDER BY nation, o_year DESC
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "FROM subquery", "EXTRACT"),
    ),
    10: TpcHQuery(
        "returned item reporting",
        """
SELECT c_custkey, c_name,
       SUM(l_extendedprice * (1 - l_discount)) AS revenue,
       c_acctbal, n_name, c_address, c_phone, c_comment
FROM customer, orders, lineitem, nation
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate >= DATE '1993-10-01'
  AND o_orderdate < DATE '1994-01-01'
  AND l_returnflag = 'R'
  AND c_nationkey = n_nationkey
GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
ORDER BY revenue DESC
LIMIT 20
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    11: TpcHQuery(
        "important stock identification",
        """
SELECT ps_partkey,
       SUM(ps_supplycost * ps_availqty) AS value
FROM partsupp, supplier, nation
WHERE ps_suppkey = s_suppkey
  AND s_nationkey = n_nationkey
  AND n_name = 'GERMANY'
GROUP BY ps_partkey
HAVING SUM(ps_supplycost * ps_availqty) > (
    SELECT SUM(ps_supplycost * ps_availqty) * 0.0001000000
    FROM partsupp, supplier, nation
    WHERE ps_suppkey = s_suppkey
      AND s_nationkey = n_nationkey
      AND n_name = 'GERMANY'
)
ORDER BY value DESC
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "scalar subquery"),
    ),
    12: TpcHQuery(
        "shipping modes and order priority",
        """
SELECT l_shipmode,
       SUM(CASE WHEN o_orderpriority = '1-URGENT'
                     OR o_orderpriority = '2-HIGH'
                THEN 1 ELSE 0 END) AS high_line_count,
       SUM(CASE WHEN o_orderpriority <> '1-URGENT'
                     AND o_orderpriority <> '2-HIGH'
                THEN 1 ELSE 0 END) AS low_line_count
FROM orders, lineitem
WHERE o_orderkey = l_orderkey
  AND l_shipmode IN ('MAIL', 'SHIP')
  AND l_commitdate < l_receiptdate
  AND l_shipdate < l_commitdate
  AND l_receiptdate >= DATE '1994-01-01'
  AND l_receiptdate < DATE '1995-01-01'
GROUP BY l_shipmode
ORDER BY l_shipmode
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    13: TpcHQuery(
        "customer distribution",
        """
SELECT c_count, COUNT(*) AS custdist
FROM (
    SELECT c_custkey, COUNT(o_orderkey) AS c_count
    FROM customer
    LEFT OUTER JOIN orders
      ON c_custkey = o_custkey
         AND o_comment NOT LIKE '%special%requests%'
    GROUP BY c_custkey
) c_orders
GROUP BY c_count
ORDER BY custdist DESC, c_count DESC
""",
        UNSUPPORTED,
        ("column aliases",),
    ),
    14: TpcHQuery(
        "promotion effect",
        """
SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%'
                         THEN l_extendedprice * (1 - l_discount)
                         ELSE 0 END)
       / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
FROM lineitem, part
WHERE l_partkey = p_partkey
  AND l_shipdate >= DATE '1995-09-01'
  AND l_shipdate < DATE '1995-10-01'
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    15: TpcHQuery(
        "top supplier",
        """
WITH revenue AS (
    SELECT l_suppkey AS supplier_no,
           SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
    FROM lineitem
    WHERE l_shipdate >= DATE '1996-01-01'
      AND l_shipdate < DATE '1996-04-01'
    GROUP BY l_suppkey
)
SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
FROM supplier, revenue
WHERE s_suppkey = supplier_no
  AND total_revenue = (
      SELECT MAX(total_revenue)
      FROM revenue
  )
ORDER BY s_suppkey
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "scalar subquery over a CTE"),
    ),
    16: TpcHQuery(
        "parts/supplier relationship",
        """
SELECT p_brand, p_type, p_size,
       COUNT(DISTINCT ps_suppkey) AS supplier_cnt
FROM partsupp, part
WHERE p_partkey = ps_partkey
  AND p_brand <> 'Brand#45'
  AND p_type NOT LIKE 'MEDIUM POLISHED%'
  AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
  AND ps_suppkey NOT IN (
      SELECT s_suppkey
      FROM supplier
      WHERE s_comment LIKE '%Customer%Complaints%'
  )
GROUP BY p_brand, p_type, p_size
ORDER BY supplier_cnt DESC, p_brand, p_type, p_size
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "COUNT(DISTINCT)", "subquery in NOT IN"),
    ),
    17: TpcHQuery(
        "small-quantity-order revenue",
        """
SELECT SUM(l_extendedprice) / 7.0 AS avg_yearly
FROM lineitem, part
WHERE p_partkey = l_partkey
  AND p_brand = 'Brand#23'
  AND p_container = 'MED BOX'
  AND l_quantity < (
      SELECT 0.2 * AVG(l_quantity)
      FROM lineitem
      WHERE l_partkey = p_partkey
  )
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "scalar subquery"),
    ),
    18: TpcHQuery(
        "large volume customer",
        """
SELECT c_name, c_custkey, o_orderkey,
       o_orderdate, o_totalprice, SUM(l_quantity) AS total_quantity
FROM customer, orders, lineitem
WHERE c_custkey = o_custkey
  AND o_orderkey = l_orderkey
  AND c_custkey IN (
      SELECT o_custkey
      FROM orders
      JOIN lineitem ON o_orderkey = l_orderkey
      GROUP BY o_custkey
      HAVING SUM(l_quantity) > 312
  )
GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
HAVING SUM(l_quantity) > 312
ORDER BY o_totalprice DESC, o_orderdate
LIMIT 100
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "subquery in IN"),
    ),
    19: TpcHQuery(
        "discounted revenue",
        """
SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem, part
WHERE (
      p_partkey = l_partkey
      AND p_brand = 'Brand#12'
      AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
      AND l_quantity >= 1 AND l_quantity <= 11
      AND p_size BETWEEN 1 AND 5
      AND l_shipmode IN ('AIR', 'AIR REG')
      AND l_shipinstruct = 'DELIVER IN PERSON'
  ) OR (
      p_partkey = l_partkey
      AND p_brand = 'Brand#23'
      AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
      AND l_quantity >= 10 AND l_quantity <= 20
      AND p_size BETWEEN 1 AND 10
      AND l_shipmode IN ('AIR', 'AIR REG')
      AND l_shipinstruct = 'DELIVER IN PERSON'
  ) OR (
      p_partkey = l_partkey
      AND p_brand = 'Brand#34'
      AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
      AND l_quantity >= 20 AND l_quantity <= 30
      AND p_size BETWEEN 1 AND 15
      AND l_shipmode IN ('AIR', 'AIR REG')
      AND l_shipinstruct = 'DELIVER IN PERSON'
  )
""",
        PARTIAL,
        ("column aliases", "comma JOIN"),
    ),
    20: TpcHQuery(
        "potential part promotion",
        """
SELECT s_name, s_address
FROM supplier, nation
WHERE s_nationkey = n_nationkey
  AND n_name = 'CANADA'
  AND s_suppkey IN (
      SELECT ps_suppkey
      FROM partsupp
      WHERE ps_partkey IN (
          SELECT p_partkey
          FROM part
          WHERE p_name LIKE 'forest%'
      )
        AND ps_availqty > (
            SELECT 0.5 * SUM(l_quantity)
            FROM lineitem
            WHERE l_partkey = ps_partkey
              AND l_suppkey = ps_suppkey
              AND l_shipdate >= DATE '1994-01-01'
              AND l_shipdate < DATE '1995-01-01'
        )
  )
ORDER BY s_name
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "correlated scalar subquery", "nested subquery in IN"),
    ),
    21: TpcHQuery(
        "identifying supplier problems",
        """
SELECT s_name, COUNT(*) AS numwait
FROM supplier, lineitem l1, orders, nation
WHERE s_suppkey = l1.l_suppkey
  AND o_orderkey = l1.l_orderkey
  AND o_orderstatus = 'F'
  AND l1.l_receiptdate > l1.l_commitdate
  AND EXISTS (
      SELECT *
      FROM lineitem l2
      WHERE l2.l_orderkey = l1.l_orderkey
        AND l2.l_suppkey <> l1.l_suppkey
  )
  AND NOT EXISTS (
      SELECT *
      FROM lineitem l3
      WHERE l3.l_orderkey = l1.l_orderkey
        AND l3.l_suppkey <> l1.l_suppkey
        AND l3.l_receiptdate > l3.l_commitdate
  )
  AND s_nationkey = n_nationkey
  AND n_name = 'SAUDI ARABIA'
GROUP BY s_name
ORDER BY numwait DESC, s_name
LIMIT 100
""",
        UNSUPPORTED,
        ("column aliases", "comma JOIN", "correlated EXISTS"),
    ),
    22: TpcHQuery(
        "global sales opportunity",
        """
SELECT cntrycode, COUNT(*) AS numcust,
       SUM(c_acctbal) AS totacctbal
FROM (
    SELECT SUBSTR(c_phone, 1, 2) AS cntrycode, c_acctbal
    FROM customer
    WHERE SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
      AND c_acctbal > (
          SELECT AVG(c_acctbal)
          FROM customer
          WHERE c_acctbal > 0.00
            AND SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
      )
      AND NOT EXISTS (
          SELECT *
          FROM orders
          WHERE o_custkey = c_custkey
      )
) custsale
GROUP BY cntrycode
ORDER BY cntrycode
""",
        UNSUPPORTED,
        ("column aliases", "FROM subquery", "SUBSTR", "correlated scalar subquery", "correlated EXISTS"),
    ),
}


def get_query(number: int) -> TpcHQuery:
    try:
        return QUERIES[number]
    except KeyError as error:
        valid = ", ".join(str(key) for key in sorted(QUERIES))
        raise SystemExit(f"unknown TPC-H query {number}; expected one of: {valid}") from error
