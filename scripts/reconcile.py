"""Compare one-minute candles reconstructed from trades with a reference CSV."""

import argparse
import json
import sys
from contextlib import nullcontext
from pathlib import Path

from scripts.replay_csv import new_output
from services.market_data.reconcile import reconcile


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trades", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("--grace-seconds", type=int, default=5)
    policy = parser.add_mutually_exclusive_group()
    policy.add_argument("--tolerance-bps", type=float, default=0)
    policy.add_argument("--exact", action="store_true", help="compare parsed numbers without any tolerance")
    parser.add_argument("--output", type=Path, help="new JSON file (default stdout)")
    args = parser.parse_args(argv)
    try:
        with (
            args.trades.open(encoding="utf-8-sig", newline="") as trades,
            args.reference.open(encoding="utf-8-sig", newline="") as reference,
            new_output(args.output) if args.output else nullcontext(sys.stdout) as output,
        ):
            report = reconcile(
                trades, reference, grace_seconds=args.grace_seconds, tolerance_bps=args.tolerance_bps, exact=args.exact
            )
            json.dump(report, output, allow_nan=False, indent=2)
            output.write("\n")
    except (OSError, ValueError, OverflowError) as exc:
        print(f"reconciliation failed: {exc}", file=sys.stderr)
        return 2
    return int(bool(report["differences"]))


if __name__ == "__main__":
    sys.exit(main())
