# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for scripts/bench/check.py exact and float-tolerance parity rules."""

from __future__ import annotations

import math
import sys
import unittest
from collections import namedtuple
from decimal import Decimal, Inexact, localcontext
from itertools import permutations
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check import compare  # noqa: E402


class CompareOracleTests(unittest.TestCase):
    def test_rejects_large_integer_off_by_one(self) -> None:
        with self.assertRaises(ValueError):
            compare([[100_000_000_000]], [[100_000_000_001]])

    def test_rejects_large_decimal_cent_mismatch(self) -> None:
        with self.assertRaises(ValueError):
            compare([[Decimal("200000000.00")]], [[Decimal("200000000.01")]])

    def test_rejects_int_beyond_float64_precision(self) -> None:
        with self.assertRaises(ValueError):
            compare([[2**53]], [[2**53 + 1]])

    def test_rejects_mixed_int_and_float_beyond_precision(self) -> None:
        with self.assertRaises(ValueError):
            compare([[2**53 + 1]], [[float(2**53)]])
        with self.assertRaises(ValueError):
            compare([[float(2**53)]], [[2**53 + 1]])

    def test_rejects_bool_vs_numeric(self) -> None:
        row_tuple = namedtuple("Row", "value")
        for pair in (
            (True, 1),
            (1, True),
            (False, 0),
            (0, False),
            (True, 1.0),
            (True, Decimal("1")),
            ([True], [1]),
            ({True}, {1}),
            (frozenset([True]), frozenset([1])),
            ({True: "x"}, {1: "x"}),
            ({(True,): "x"}, {(1,): "x"}),
            (row_tuple(True), (1,)),
        ):
            with self.subTest(pair=pair):
                with self.assertRaises(ValueError):
                    compare([[pair[0]]], [[pair[1]]])

    def test_accepts_float_tolerance(self) -> None:
        delta = compare([[0.1 + 0.2]], [[0.3]])
        self.assertGreater(delta, 0.0)
        self.assertLess(delta, 1e-15)

    def test_accepts_exact_numeric_matches(self) -> None:
        row_tuple = namedtuple("Row", "value")
        self.assertEqual(compare([[2**53 + 1]], [[2**53 + 1]]), 0.0)
        self.assertEqual(compare([[Decimal("200000000.00")]], [[Decimal("200000000.0")]]), 0.0)
        self.assertEqual(compare([[100]], [[Decimal("100.00")]]), 0.0)
        self.assertEqual(compare([[True, False]], [[True, False]]), 0.0)
        self.assertEqual(compare([[1]], [[1.0]]), 0.0)
        self.assertEqual(compare([[Decimal("1.5")]], [[1.5]]), 0.0)
        self.assertEqual(compare([[row_tuple(True)]], [[(True,)]]), 0.0)
        self.assertEqual(compare([[{float("nan"): 1}]], [[{float("nan"): 1}]]), 0.0)
        self.assertEqual(compare([[{True, False}]], [[{False, True}]]), 0.0)

    def test_mixed_decimal_float_requires_explicit_contract(self) -> None:
        with self.assertRaises(ValueError):
            compare([[Decimal("0.3")]], [[0.1 + 0.2]])
        delta = compare([[Decimal("0.3")]], [[0.1 + 0.2]], float_columns={0})
        self.assertGreater(delta, 0.0)
        self.assertLess(delta, 1e-15)
        delta_all = compare([[Decimal("0.3")]], [[0.1 + 0.2]], allow_mixed_float=True)
        self.assertGreater(delta_all, 0.0)
        # Unselected column rejects mixed decimal/float even when within tolerance.
        with self.assertRaises(ValueError):
            compare(
                [[Decimal("0.3"), Decimal("0.3")]],
                [[0.1 + 0.2, 0.1 + 0.2]],
                float_columns={0},
            )

    def test_mixed_tolerance_exact_rational_and_context_independence(self) -> None:
        # Exceeds abs_tol by 1e-150; must be rejected.
        with self.assertRaises(ValueError):
            compare([[Decimal("-1e-150")]], [[1e-9]], float_columns={0})
        with self.assertRaises(ValueError):
            compare([[Decimal("-1e-1000")]], [[1e-9]], float_columns={0})
        # Zero tolerance rejects any unequal value regardless of magnitude.
        with self.assertRaises(ValueError):
            compare(
                [[Decimal("1e-1000100")]],
                [[0.0]],
                float_columns={0},
                abs_tol=0.0,
                rel_tol=0.0,
            )
        # Extreme exponents do not raise decimal.Overflow.
        with self.assertRaises(ValueError):
            compare([[Decimal("1e1000000")]], [[1.0]], float_columns={0})
        # Infinite tolerance still reports actual finite delta.
        self.assertEqual(
            compare([[1]], [[1.5]], abs_tol=math.inf, allow_mixed_float=True),
            0.5,
        )
        # Caller decimal traps (e.g. Inexact) do not break mixed tolerance checks.
        with localcontext() as ctx:
            ctx.traps[Inexact] = True
            delta = compare([[Decimal("0.3")]], [[0.1 + 0.2]], float_columns={0})
            self.assertGreater(delta, 0.0)

    def test_nan_dict_order_independence_and_frozenset_cardinality(self) -> None:
        for make_nan in (lambda: float("nan"), lambda: Decimal("NaN")):
            items = [(make_nan(), v) for v in (0.0, 1e-9, -1e-9)]
            expected = dict(items)
            for order in permutations(items):
                self.assertEqual(compare([[expected]], [[dict(order)]]), 0.0)
        # Distinct NaNs in frozenset preserve cardinality.
        two_nans = frozenset([float("nan"), float("nan")])
        one_nan = frozenset([float("nan")])
        with self.assertRaises(ValueError):
            compare([[{two_nans: "x"}]], [[{one_nan: "x"}]])
        with self.assertRaises(ValueError):
            compare([[two_nans]], [[one_nan]])
        # Large colliding NaN bucket matches iteratively in any insertion order.
        eps = 2**-30
        large_x = {float("nan"): 2 * i * eps for i in range(1024)}
        large_y = {float("nan"): (2 * i + 1) * eps for i in range(1024)}
        # Every paired difference is the dyadic eps, so the worst delta is exactly eps.
        self.assertEqual(compare([[large_x]], [[large_y]]), eps)
        self.assertEqual(compare([[large_x]], [[dict(reversed(large_y.items()))]]), eps)

    def test_nan_inf_and_huge_ints(self) -> None:
        self.assertEqual(compare([[float("nan")]], [[float("nan")]]), 0.0)
        self.assertEqual(compare([[Decimal("NaN")]], [[Decimal("sNaN")]]), 0.0)
        self.assertEqual(compare([[float("inf")]], [[float("inf")]]), 0.0)
        with self.assertRaises(ValueError):
            compare([[float("inf")]], [[float("-inf")]])
        with self.assertRaises(ValueError):
            compare([[10**400]], [[float("inf")]])
        with self.assertRaises(ValueError):
            compare([[Decimal("NaN")]], [[1]])
        with self.assertRaises(ValueError):
            compare([[Decimal("NaN")]], [[float("nan")]])
        self.assertEqual(
            compare([[Decimal("NaN")]], [[float("nan")]], allow_mixed_float=True),
            0.0,
        )
        # Huge integer formatting preserves row/column location.
        with self.assertRaises(ValueError) as ctx:
            compare([[10**5000]], [[0]])
        self.assertIn("row 0 column 0", str(ctx.exception))

    def test_nested_containers_and_structural_errors(self) -> None:
        self.assertGreater(compare([[[0.1 + 0.2], {"k": 0.3}]], [[[0.3], {"k": 0.1 + 0.2}]]), 0.0)
        with self.assertRaises(ValueError):
            compare([[(1, 2)]], [[[1, 2]]])
        with self.assertRaises(ValueError):
            compare([[{1}]], [[frozenset([1])]])
        with self.assertRaises(ValueError):
            compare([[1]], [[1], [2]])
        with self.assertRaises(ValueError):
            compare([[1, 2]], [[1]])
        with self.assertRaises(ValueError):
            compare([[1]], [[1]], abs_tol=-1.0)
        with self.assertRaises(ValueError):
            compare([[1]], [[1]], rel_tol=math.nan)


if __name__ == "__main__":
    unittest.main()
