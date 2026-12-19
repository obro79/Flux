import json
import math
import random
import shutil
import subprocess
from io import StringIO
from pathlib import Path

import pytest

from services.consumer.indicators import IndicatorSet
from services.market_data.trace import build_trace

NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(not NODE, reason="Node.js is required to check browser indicator parity")
MODULE = Path(__file__).resolve().parents[1] / "services/replay/indicators.js"
RUNNER = """
const FluxIndicators = require(process.argv[1]);
const prices = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
const engine = new FluxIndicators();
for (const invalid of [0, -1, Infinity, NaN]) {
  require("node:assert/strict").throws(() => engine.add(invalid), RangeError);
}
console.log(JSON.stringify(prices.map(price => engine.add(price))));
"""


def test_browser_indicators_match_python_through_warmup_and_eviction():
    rng = random.Random(42)
    price = 1e12
    streams = [
        [rng.uniform(10, 100) for _ in range(200)],
        [42.0] * 40 + list(range(41, 0, -1)),
        [price, math.nextafter(price, math.inf)] * 30,
    ]
    for prices in streams:
        run = subprocess.run(
            [NODE, "-e", RUNNER, str(MODULE)],
            input=json.dumps(prices),
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        python = IndicatorSet()
        for price, actual in zip(prices, json.loads(run.stdout), strict=True):
            expected = python.add(price)
            assert actual == pytest.approx(expected, rel=1e-12, abs=1e-15)
            # Adjacent-float log returns can be smaller than the general tolerance.
            if expected["volatility_20"] is not None:
                assert actual["volatility_20"] == pytest.approx(expected["volatility_20"], rel=1e-12, abs=0)


def test_browser_and_python_keep_the_first_payload_per_market_minute():
    source = """exchange,product_id,trade_id,time,price,size,side,received_at
x,A,01,2026-01-01T00:00:10.000001Z,10,1,BUY,
x,B,01,2026-01-01T00:00:10.000001Z,20,1,BUY,
x,A,01,2026-01-01T01:00:10.000001+01:00,10,1,BUY,2026-01-01T00:00:11Z
x,A,01,2026-01-01T00:00:10.000002Z,10,1,BUY,
x,A,01,2026-01-01T00:00:10.000001Z,10,1,SELL,
x,A,01,2026-01-01T00:00:10.000001Z,10,2,BUY,
x,A,01,2026-01-01T00:00:10.000001Z,11,1,BUY,
x,A,01,2026-01-01T00:01:10Z,30,1,BUY,
x,A,02,2026-01-01T00:00:10Z,60,1,BUY,
x,A,01,2026-01-01T00:00:10.000001Z,10,1,BUY,
x,A,03,2026-01-01T00:01:11Z,0,1,BUY,
"""
    runner = """
const {addIndicators} = require(process.argv[1]);
const tape = require(process.argv[2]);
const markets = tape.read(require("node:fs").readFileSync(0, "utf8"));
addIndicators(markets);
console.log(JSON.stringify(markets));
"""
    run = subprocess.run(
        [NODE, "-e", runner, str(MODULE), str(MODULE.with_name("tape.js"))],
        input=source,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert json.loads(run.stdout) == build_trace(StringIO(source), with_indicators=True)
