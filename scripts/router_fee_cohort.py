"""Compare fee profiles on decisions that completed at every fee and delay."""

from collections import defaultdict


def common_profiles(groups, summarize):
    """Compare every fee and delay on the same complete decisions for this order."""
    orders = defaultdict(dict)
    for (side, quantity, profile, delay), rows in groups.items():
        orders[side, quantity][profile, delay] = rows

    scenarios = []
    for (side, quantity), cells in orders.items():
        common = set.intersection(
            *({pair for pair, row in rows.items() if row.status == "complete"} for rows in cells.values())
        )
        for (profile, delay), rows in cells.items():
            scenarios.append(
                dict(
                    side=side,
                    quantity=quantity,
                    profile=profile,
                    delay=delay,
                    paired=summarize([rows[pair] for pair in common]),
                )
            )
    return scenarios
