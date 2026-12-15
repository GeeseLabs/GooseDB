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

"""Row-level value parity checker for paired engine runs.

Comparison contract:
- Booleans are separated from numeric types (``True`` never matches ``1``).
- Exact numbers (``int`` and ``Decimal``) are compared with full precision and
  never rounded through ``float`` or accepted under float tolerance.
- Floating-point pairs (``float`` vs ``float``) allow ``math.isclose`` tolerance
  (default ``abs_tol=1e-9``, ``rel_tol=1e-10``) and treat paired NaNs as equal.
- Mixed exact-vs-float pairs require exact mathematical equality by default
  (via ``Decimal.from_float`` so e.g. ``2**53 + 1`` never matches
  ``float(2**53)``). Callers with an explicit float output contract may opt in
  per column via ``float_columns`` or globally via ``allow_mixed_float=True``.
"""

from __future__ import annotations

import math
from collections import Counter, deque
from collections.abc import Collection
from decimal import Decimal
from fractions import Fraction
from typing import Any

DEFAULT_ABS_TOL = 1e-9
DEFAULT_REL_TOL = 1e-10

# Finite IEEE-754 binary64 values lie in [5e-324, 1.8e308], and any nonzero
# difference between two products of finite binary64 values is at least 2^-2148
# (> 10^-650). Decimal exponents outside [-700, 400] can therefore be decided
# analytically without materializing huge exact rationals.
_MAX_EXACT_RATIONAL_EXP = 400
_MIN_EXACT_RATIONAL_EXP = -700


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_exact_number(v: Any) -> bool:
    return isinstance(v, Decimal) or _is_int(v)


def _is_decimal_nan(v: Any) -> bool:
    return isinstance(v, Decimal) and v.is_nan()


def _safe_repr(v: Any) -> str:
    try:
        return repr(v)
    except ValueError:
        if _is_int(v):
            return f"<int bit_length={v.bit_length()}>"
        return f"<{type(v).__name__}>"


def _to_exact_decimal(v: int | Decimal | float) -> Decimal:
    if isinstance(v, Decimal):
        return v
    if isinstance(v, float):
        return Decimal.from_float(v)
    return Decimal(v)


def _decimal_to_fraction(d: Decimal) -> Fraction:
    sign, digits, exp = d.as_tuple()
    assert isinstance(exp, int)
    coeff = 0
    for digit in digits:
        coeff = coeff * 10 + digit
    if sign:
        coeff = -coeff
    if exp >= 0:
        return Fraction(coeff * (10**exp), 1)
    return Fraction(coeff, 10 ** (-exp))


def _fraction_to_float_saturating(value: Fraction) -> float:
    try:
        return float(value)
    except OverflowError:
        return float("inf")


def _mixed_within_tol(
    exact: int | Decimal,
    flt: float,
    *,
    abs_tol: float,
    rel_tol: float,
) -> float | None:
    """Exact, decimal-context-independent tolerance check for exact vs float."""
    exact_nan = _is_decimal_nan(exact)
    flt_nan = math.isnan(flt)
    if exact_nan or flt_nan:
        return 0.0 if (exact_nan and flt_nan) else None

    if math.isinf(flt):
        if isinstance(exact, Decimal) and exact.is_infinite():
            return 0.0 if (exact > 0) == (flt > 0) else None
        return None
    if isinstance(exact, Decimal) and exact.is_infinite():
        return None

    # Exact mathematical equality check (handles e.g. 1 == 1.0 and large ints).
    flt_dec = Decimal.from_float(flt)
    if exact == flt_dec:
        return 0.0

    # With both tolerances zero, only exact equality passes.
    if abs_tol == 0.0 and rel_tol == 0.0:
        return None

    inf_tol = math.isinf(abs_tol) or math.isinf(rel_tol)

    if isinstance(exact, Decimal):
        if exact == 0:
            fx = Fraction(0)
        else:
            adj = exact.adjusted()
            if adj > _MAX_EXACT_RATIONAL_EXP:
                if inf_tol:
                    return float("inf")
                if rel_tol < 1.0:
                    return None
                same_sign = (exact > 0) == (flt > 0)
                if flt == 0.0 or same_sign or rel_tol > 1.0:
                    return float("inf")
                return None
            if adj < _MIN_EXACT_RATIONAL_EXP:
                if inf_tol:
                    return abs(flt)
                if flt == 0.0:
                    if abs_tol > 0.0 or rel_tol >= 1.0:
                        return 0.0
                    return None
                fy_abs = abs(Fraction(flt))
                bound = max(Fraction(abs_tol), Fraction(rel_tol) * fy_abs)
                same_sign = (exact > 0) == (flt > 0)
                if same_sign:
                    return abs(flt) if bound >= fy_abs else None
                return abs(flt) if bound > fy_abs else None
            fx = _decimal_to_fraction(exact)
    else:
        if exact.bit_length() > 1400:
            if inf_tol:
                return float("inf")
            if rel_tol < 1.0:
                return None
            same_sign = (exact > 0) == (flt > 0)
            if flt == 0.0 or same_sign or rel_tol > 1.0:
                return float("inf")
            return None
        fx = Fraction(exact)

    fy = Fraction(flt)
    delta = abs(fx - fy)
    if inf_tol:
        return _fraction_to_float_saturating(delta)
    bound = max(Fraction(abs_tol), Fraction(rel_tol) * max(abs(fx), abs(fy)))
    if delta <= bound:
        return _fraction_to_float_saturating(delta)
    return None


def _canonical_key(k: Any) -> Any:
    """Type-aware exact key signature for dictionary and set comparison."""
    if isinstance(k, bool):
        return ("bool", k)
    if _is_exact_number(k):
        if _is_decimal_nan(k):
            return ("dec_nan",)
        return ("exact", k)
    if isinstance(k, float):
        if math.isnan(k):
            return ("float_nan",)
        return ("exact", Decimal.from_float(k))
    if isinstance(k, tuple):
        return ("tuple", tuple(_canonical_key(e) for e in k))
    if isinstance(k, frozenset):
        counts = Counter(_canonical_key(e) for e in k)
        return ("frozenset", frozenset(counts.items()))
    return ("other", k)


def _min_bottleneck_match(edges: list[list[tuple[int, float]]], n: int) -> float | None:
    """Minimum worst-edge weight over all perfect bipartite matchings, or None."""
    if n == 0:
        return 0.0
    if n == 1:
        return edges[0][0][1] if edges[0] else None

    def has_perfect_matching(limit: float) -> bool:
        match_l = [-1] * n
        match_r = [-1] * n
        for start in range(n):
            if match_l[start] != -1:
                continue
            parent_l = [-1] * n
            parent_r = [-1] * n
            visited_r = [False] * n
            queue: deque[int] = deque([start])
            found_r = -1
            while queue and found_r == -1:
                u = queue.popleft()
                for v, w in edges[u]:
                    if w > limit or visited_r[v]:
                        continue
                    visited_r[v] = True
                    parent_r[v] = u
                    next_u = match_r[v]
                    if next_u == -1:
                        found_r = v
                        break
                    parent_l[next_u] = v
                    queue.append(next_u)
            if found_r == -1:
                return False
            v = found_r
            while v != -1:
                u = parent_r[v]
                prev_v = parent_l[u]
                match_r[v] = u
                match_l[u] = v
                v = prev_v
        return True

    weights = sorted({w for adj in edges for _, w in adj})
    if not weights or not has_perfect_matching(weights[-1]):
        return None
    lo, hi = 0, len(weights) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if has_perfect_matching(weights[mid]):
            hi = mid
        else:
            lo = mid + 1
    return weights[lo]


def _compare_dicts(
    x: dict[Any, Any],
    y: dict[Any, Any],
    *,
    abs_tol: float,
    rel_tol: float,
    allow_mixed_float: bool,
) -> float | None:
    if len(x) != len(y):
        return None
    x_by_sig: dict[Any, list[Any]] = {}
    for xk, xv in x.items():
        x_by_sig.setdefault(_canonical_key(xk), []).append(xv)
    y_by_sig: dict[Any, list[Any]] = {}
    for yk, yv in y.items():
        y_by_sig.setdefault(_canonical_key(yk), []).append(yv)

    if x_by_sig.keys() != y_by_sig.keys():
        return None

    worst = 0.0
    for sig, x_vals in x_by_sig.items():
        y_vals = y_by_sig[sig]
        if len(x_vals) != len(y_vals):
            return None
        if len(x_vals) == 1:
            delta = _compare_value(
                x_vals[0],
                y_vals[0],
                abs_tol=abs_tol,
                rel_tol=rel_tol,
                allow_mixed_float=allow_mixed_float,
            )
            if delta is None:
                return None
            worst = max(worst, delta)
            continue
        edges: list[list[tuple[int, float]]] = []
        for xv in x_vals:
            adj: list[tuple[int, float]] = []
            for j, yv in enumerate(y_vals):
                delta = _compare_value(
                    xv,
                    yv,
                    abs_tol=abs_tol,
                    rel_tol=rel_tol,
                    allow_mixed_float=allow_mixed_float,
                )
                if delta is not None:
                    adj.append((j, delta))
            if not adj:
                return None
            edges.append(adj)
        bucket_worst = _min_bottleneck_match(edges, len(x_vals))
        if bucket_worst is None:
            return None
        worst = max(worst, bucket_worst)
    return worst


def _compare_value(
    x: Any,
    y: Any,
    *,
    abs_tol: float,
    rel_tol: float,
    allow_mixed_float: bool,
) -> float | None:
    """Returns float delta if values match, or None if they differ."""
    if isinstance(x, bool) or isinstance(y, bool):
        return 0.0 if (isinstance(x, bool) and isinstance(y, bool) and x is y) else None

    if _is_exact_number(x) and _is_exact_number(y):
        x_nan = _is_decimal_nan(x)
        y_nan = _is_decimal_nan(y)
        if x_nan or y_nan:
            return 0.0 if (x_nan and y_nan) else None
        return 0.0 if x == y else None

    if isinstance(x, float) and isinstance(y, float):
        if math.isnan(x) and math.isnan(y):
            return 0.0
        if x == y:
            return 0.0
        if math.isclose(x, y, abs_tol=abs_tol, rel_tol=rel_tol):
            return abs(x - y)
        return None

    if _is_exact_number(x) and isinstance(y, float):
        if allow_mixed_float:
            return _mixed_within_tol(x, y, abs_tol=abs_tol, rel_tol=rel_tol)
        if _is_decimal_nan(x) or math.isnan(y):
            return None
        return 0.0 if _to_exact_decimal(x) == Decimal.from_float(y) else None

    if isinstance(x, float) and _is_exact_number(y):
        if allow_mixed_float:
            return _mixed_within_tol(y, x, abs_tol=abs_tol, rel_tol=rel_tol)
        if math.isnan(x) or _is_decimal_nan(y):
            return None
        return 0.0 if Decimal.from_float(x) == _to_exact_decimal(y) else None

    if isinstance(x, (list, tuple)) or isinstance(y, (list, tuple)):
        same_family = (isinstance(x, list) and isinstance(y, list)) or (
            isinstance(x, tuple) and isinstance(y, tuple)
        )
        if not same_family or len(x) != len(y):
            return None
        worst = 0.0
        for ex, ey in zip(x, y):
            delta = _compare_value(
                ex,
                ey,
                abs_tol=abs_tol,
                rel_tol=rel_tol,
                allow_mixed_float=allow_mixed_float,
            )
            if delta is None:
                return None
            worst = max(worst, delta)
        return worst

    if isinstance(x, (set, frozenset)) or isinstance(y, (set, frozenset)):
        same_family = (isinstance(x, set) and isinstance(y, set)) or (
            isinstance(x, frozenset) and isinstance(y, frozenset)
        )
        if not same_family or len(x) != len(y):
            return None
        return (
            0.0
            if Counter(_canonical_key(e) for e in x) == Counter(_canonical_key(e) for e in y)
            else None
        )

    if isinstance(x, dict) or isinstance(y, dict):
        if not (isinstance(x, dict) and isinstance(y, dict)):
            return None
        return _compare_dicts(
            x,
            y,
            abs_tol=abs_tol,
            rel_tol=rel_tol,
            allow_mixed_float=allow_mixed_float,
        )

    return 0.0 if x == y else None


def compare(
    expected: list[Any],
    actual: list[Any],
    *,
    abs_tol: float = DEFAULT_ABS_TOL,
    rel_tol: float = DEFAULT_REL_TOL,
    float_columns: Collection[int] = (),
    allow_mixed_float: bool = False,
) -> float:
    """Raises ValueError if two result sets differ; returns worst float delta."""
    if abs_tol < 0.0 or rel_tol < 0.0 or math.isnan(abs_tol) or math.isnan(rel_tol):
        raise ValueError(f"invalid tolerances: abs_tol={abs_tol!r}, rel_tol={rel_tol!r}")
    if len(expected) != len(actual):
        raise ValueError(f"rows differ: {len(expected)} vs {len(actual)}")
    float_col_set = set(float_columns)
    worst = 0.0
    for i, (a, b) in enumerate(zip(expected, actual)):
        if len(a) != len(b):
            raise ValueError(f"row {i}: width differs ({len(a)} vs {len(b)})")
        for j, (x, y) in enumerate(zip(a, b)):
            delta = _compare_value(
                x,
                y,
                abs_tol=abs_tol,
                rel_tol=rel_tol,
                allow_mixed_float=allow_mixed_float or (j in float_col_set),
            )
            if delta is None:
                raise ValueError(
                    f"row {i} column {j}: {_safe_repr(x)} vs {_safe_repr(y)}"
                )
            worst = max(worst, delta)
    return worst
