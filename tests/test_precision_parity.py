"""Check CLI and browser reconciliation against known decimal differences."""

import json
import shutil
import subprocess
from io import StringIO
from pathlib import Path

import pytest

from services.market_data.reconcile import reconcile

NODE = shutil.which("node")
TRADES = """exchange,product_id,trade_id,time,price,size,side
kraken,DOGE-USD,a,2026-01-01T00:00:01Z,0.120001,1e-8,BUY
kraken,DOGE-USD,b,2026-01-01T00:00:02Z,0.120003,1e-8,SELL
kraken,DOGE-USD,c,2026-01-01T00:01:01Z,0.120004,1e-8,BUY
kraken,DOGE-USD,d,2026-01-01T00:01:02Z,0.120006,1e-8,SELL
kraken,DOGE-USD,e,2026-01-01T00:02:01Z,0.125000,1e-8,BUY
"""
# Equal sizes give VWAPs of .120002 and .120005. At these prices the relative
# floor is about 12e-12. Deltas are 11/13e-12 for price and .9/1.1e-12 for volume.
REFERENCE = """exchange,product_id,timestamp,open,high,low,close,volume,trades,vwap
kraken,DOGE-USD,2026-01-01T00:00:00Z,.120001,.120003,.120001,.120002999989,2.00009e-8,2,.120002000011
kraken,DOGE-USD,2026-01-01T00:01:00Z,.120004,.120006,.120004,.120005999987,2.00011e-8,2,.120005000013
kraken,DOGE-USD,2026-01-01T00:02:00Z,.125,.125,.125,.125,.00000001,1,.125
"""
FIELDS = ["close", "volume", "vwap"]


@pytest.mark.skipif(NODE is None, reason="Node.js is unavailable")
@pytest.mark.parametrize(
    "options,expected",
    [
        ({}, [[], FIELDS, []]),
        ({"exact": True}, [FIELDS, FIELDS, []]),
        ({"tolerance_bps": 0.5}, [[], ["volume"], []]),
    ],
)
def test_fine_price_and_volume_parity(options, expected):
    report = reconcile(StringIO(TRADES), StringIO(REFERENCE), **options)
    script = """
        const tape = require('./services/replay/tape.js');
        const cmp = require('./services/replay/compare.js');
        const [trades, reference, opts] = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
        const rows = cmp.compare(cmp.candles(tape.read(trades)), cmp.read(reference), opts.tolerance_bps, opts);
        console.log(JSON.stringify(rows));
    """
    result = subprocess.run(
        [NODE, "-e", script],
        cwd=Path(__file__).resolve().parents[1],
        input=json.dumps([TRADES, REFERENCE, options]),
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )
    rows = json.loads(result.stdout)
    assert [(row["status"], row["fields"]) for row in rows] == [
        ("changed" if fields else "match", fields) for fields in expected
    ]
    matches = expected.count([])
    assert report["counts"] == dict(match=matches, changed=3 - matches, extra=0, missing=0)
    assert report["differences"] == [row for row in rows if row["status"] == "changed"]
