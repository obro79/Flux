from itertools import product

import pytest

from scripts.analyze_router_study import DELAYS, ORDERS, PROFILES, Observation, paired
from scripts.router_fee_cohort import common_profiles


def groups():
    return {
        (side, size, profile, delay): {
            1: Observation("complete", 2, 5, 4, -1, 80),
            2: Observation("complete", 2, 5, -1, -6, -20),
        }
        for (side, size), profile, delay in product(ORDERS, PROFILES, DELAYS)
    }


@pytest.mark.parametrize("status", [None, "partial", "unavailable", "no-baseline"])
def test_one_missing_comparison_excludes_decision_only_for_its_order(status):
    data = groups()
    cell = data["buy", 5, "active", 1000]
    if status is None:
        del cell[1]
    else:
        cell[1] = Observation(status, 2, None, None, None, None)
    data["buy", 5, "reference", 250][2] = Observation("complete", 1, 0, 0, 0, None)
    scenarios = common_profiles(data, paired)
    assert len(scenarios) == len(data)
    for row in scenarios:
        order = row["side"], row["quantity"]
        rows = data[*order, row["profile"], row["delay"]]
        assert row["paired"] == paired([rows[2]] if order == ("buy", 5) else list(rows.values()))


def test_disjoint_profiles_with_equal_counts_have_no_shared_decisions():
    data = groups()
    for (_, _, profile, _), rows in data.items():
        del rows[1 if profile == "reference" else 2]
    scenarios = common_profiles(data, paired)
    assert len(scenarios) == len(data)
    assert all(row["paired"] == paired([]) for row in scenarios)
