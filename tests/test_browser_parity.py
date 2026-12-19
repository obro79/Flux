"""Replay the same physical records through the CLI and the standalone browser kernel."""

import io
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from services.market_data.csv_replay import replay_csv
from services.market_data.trace import build_trace

NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="Node.js is unavailable")
ROOT = Path(__file__).resolve().parents[1]
CASES = """exchange,product_id,trade_id,time,price,size,side,received_at
x,A,foo,2026-01-01T00:00:05Z,1,1,SELL,2026-01-01T00:01:05Z
x,B,2,2026-01-01T01:01:05.123456+01:00,3.1,4,SELL,
x,B,10,2026-01-01T00:01:05.123456Z,10,1,BUY,
x,B,10,2026-01-01T00:01:05.123457Z,99,1,BUY,
x,B,😀,2026-01-01T00:01:05.123456Z,22,1,BUY,
x,B,Ｚ,2026-01-01T00:01:05.123456Z,12,1,BUY,
x,C,a,2027-01-01T00:00:01Z,nan,0,BUY,
x,A,bar,2026-01-01T00:00:05Z,2,1,BUY,
x,B,baz,2026-01-01T00:01:05.123Z,12,1,SELL,
x,B,baz,2026-01-01T00:01:05.123Z,12,1,SELL,2026-01-01T00:01:05.122999Z
x,B,c,2026-01-01T00:01:06Z,1e308,1e308,SELL,
x,B,"two
lines",2026-01-01T00:01:06Z,1,2,BUY,
bad:exchange,B,1,2026-01-01T00:01:06Z,1,2,BUY,
x,B,1,bad,1,2,BUY,
x,B,1,2026-01-01T00:01:06Z,1,2,BID,
x,C,

"""


@pytest.mark.parametrize("text", [CASES, (ROOT / "examples/trades.csv").read_text()])
def test_browser_matches_python(text):
    script = """
      const tape = require('./services/replay/tape.js');
      const text = require('node:fs').readFileSync(0, 'utf8');
      const original = tape.read(text, 5);
      console.log(JSON.stringify([original, tape.replay(original, 0), tape.replay(original, 86400)]));
    """
    result = subprocess.run(
        [NODE, "-e", script], cwd=ROOT, input=text, text=True, capture_output=True, check=True, timeout=20
    )
    for grace, markets in zip((5, 0, 86400), json.loads(result.stdout), strict=True):
        assert markets == build_trace(io.StringIO(text), grace)
        candles = []
        replay_csv(io.StringIO(text), grace_seconds=grace, on_candle=candles.append)
        final = {}
        for market in markets:
            for event in market["events"]:
                if candle := event["candle"]:
                    final[market["exchange"], market["product"], candle["timestamp"]] = candle
        assert len(final) == len(candles)
        for row in candles:
            stamp = row.pop("timestamp").strftime("%Y-%m-%dT%H:%M:00.000Z")
            assert final[row.pop("exchange"), row.pop("product_id"), stamp] == {"timestamp": stamp, **row}
