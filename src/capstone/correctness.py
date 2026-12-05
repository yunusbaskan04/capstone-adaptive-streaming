"""Correctness checks after every run / restart (feedback item 10)."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class IdCheck:
    expected: int
    rows: int
    distinct: int
    missing: int
    duplicates: int
    out_of_range: int

    @property
    def ok(self) -> bool:
        return self.missing == 0 and self.duplicates == 0 and self.out_of_range == 0


def check_ids(expected: int, rows: int, distinct_in_range: int, out_of_range: int = 0) -> IdCheck:
    """event_ids are 0..expected-1. Missing = expected - distinct; duplicates = rows - distinct."""
    distinct_total = distinct_in_range + out_of_range
    return IdCheck(expected, rows, distinct_in_range, expected - distinct_in_range,
                   rows - distinct_total, out_of_range)


def check_id_list(expected: int, ids) -> IdCheck:
    ids = list(ids)
    in_range = {i for i in ids if 0 <= i < expected}
    oor = len({i for i in ids if not 0 <= i < expected})
    return check_ids(expected, len(ids), len(in_range), oor)


def aggregates_match(a: dict, b: dict, rel_tol: float = 1e-9) -> bool:
    """Compare {key: (count, sum)} aggregates from streaming output and batch reference."""
    if a.keys() != b.keys():
        return False
    for k in a:
        ca, sa = a[k]
        cb, sb = b[k]
        if ca != cb or abs(sa - sb) > rel_tol * max(1.0, abs(sa), abs(sb)):
            return False
    return True
