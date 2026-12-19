"""Audit a trade CSV and emit one-minute UTC candles without running any services."""

import argparse
import csv
import json
import os
import sys
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

from services.market_data.csv_replay import CANDLE_COLUMNS, replay_csv


@contextmanager
def new_output(path: Path):
    """Publish a completed text file without overwriting an existing destination."""
    if path.exists() or path.is_symlink():
        raise ValueError(f"refusing to overwrite {path}")
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline="", dir=path.parent) as staged:
        yield staged
        staged.flush()
        os.link(staged.name, path)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="UTF-8 CSV path or - for stdin")
    parser.add_argument("--output", type=Path, help="new candle CSV path (default stdout)")
    parser.add_argument("--rejects", type=Path, help="new rejected rows CSV path (default diagnostics on stderr)")
    parser.add_argument("--grace-seconds", type=int, default=5, help="0–86400, default 5")
    args = parser.parse_args(argv)
    try:
        with ExitStack() as stack:
            if args.output and args.rejects and args.output.resolve() == args.rejects.resolve():
                raise ValueError("--output and --rejects must be different files")
            source = (
                sys.stdin
                if args.input == "-"
                else stack.enter_context(open(args.input, encoding="utf-8-sig", newline=""))
            )
            output = stack.enter_context(new_output(args.output)) if args.output else sys.stdout
            candles = csv.DictWriter(output, fieldnames=CANDLE_COLUMNS)
            candles.writeheader()
            rejects = None
            if args.rejects:
                rejects = csv.writer(stack.enter_context(new_output(args.rejects)))
                rejects.writerow(("row", "reason", "detail", "fields"))

            def reject(item):
                row, reason, detail = item["row"], item["reason"], item["detail"]
                if rejects is None:
                    print(f"line {row}: {reason}: {detail}", file=sys.stderr)
                else:
                    rejects.writerow((row, reason, detail, json.dumps(item["fields"], ensure_ascii=False)))

            counts = replay_csv(source, on_candle=candles.writerow, on_reject=reject, grace_seconds=args.grace_seconds)
    except (OSError, ValueError, csv.Error) as exc:
        print(f"replay failed: {exc}", file=sys.stderr)
        return 2
    print(" ".join(f"{key}={value}" for key, value in counts.items()), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
