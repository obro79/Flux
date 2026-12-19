"""Check the browser's selected-row preview against independent Python prefix replays."""

import json
import shutil
import subprocess
from io import StringIO
from pathlib import Path

import pytest

from services.market_data.trace import build_trace

NODE = shutil.which("node")
TAPE = """exchange,product_id,trade_id,time,price,size,side,received_at
coinbase,BTC-USD,a,2026-01-01T12:00:10Z,100,2,BUY,
kraken,ETH-USD,b,2026-01-01T12:01:00Z,50,1,BUY,2026-01-01T12:01:{seconds}Z
kraken,ETH-USD,bad,2026-01-01T12:02:00Z,0,1,BUY,
coinbase,BTC-USD,b,2026-01-01T12:00:40Z,112,1,SELL,2026-01-01T12:01:03Z
coinbase,BTC-USD,c,2026-01-01T12:00:50Z,999,1,BUY,2026-01-01T12:01:05.100Z
"""


@pytest.mark.skipif(NODE is None, reason="Node.js is unavailable")
@pytest.mark.parametrize("seconds,offset,required", [("04.999999", -1, 5), ("05.000", 0, 6), ("05.000001", 1, 6)])
def test_global_deadline_and_prefix_preview(seconds, offset, required):
    text = TAPE.format(seconds=seconds)
    markets = build_trace(StringIO(text))
    selected = markets[0]["events"][1]
    script = """
        const {inspect, preview} = require('./services/replay/deadline.js');
        const markets = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
        const event = markets[0].events[1];
        const info = inspect(markets, event, 5);
        const previews = [4, 5, 6].map(seconds => preview(markets, event, seconds));
        console.log(JSON.stringify({info, previews}));
    """
    result = subprocess.run(
        [NODE, "-e", script],
        cwd=Path(__file__).resolve().parents[1],
        input=json.dumps(markets),
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )
    browser = json.loads(result.stdout)
    info = browser["info"]
    assert info["watermark"] == f"2026-01-01T12:01:{seconds}Z"
    assert (info["watermarkRow"], info["exchange"], info["product"]) == (3, "kraken", "ETH-USD")
    assert info["deadline"] == "2026-01-01T12:01:05.000Z"
    assert info["firstRow"] == selected["row"] == 5
    assert info["offsetMicros"] == offset
    assert (info["offsetMicros"] >= 0) == (selected["status"] == "late")
    assert info["requiredGrace"] == required

    # Exclude row 6, which otherwise changes the close and volume at six seconds.
    prefix = "".join(text.splitlines(keepends=True)[: selected["row"]])
    for grace, preview in zip((4, 5, 6), browser["previews"], strict=True):
        events = build_trace(StringIO(prefix), grace_seconds=grace)[0]["events"]
        assert events[-1]["status"] == ("late" if grace < required else "accepted")
        candle = next(event["candle"] for event in reversed(events) if event["candle"])
        assert preview == {"status": events[-1]["status"], "candle": candle}
