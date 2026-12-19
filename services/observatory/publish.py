"""Expose only the newest public sample to the sandbox owner, never raw logs."""

import asyncio
import json
import os
from pathlib import Path

from services.observatory.outputs import outputs
from services.observatory.sample import sample

STATUS = Path("/vercel/flux-status.json")
INTERVAL = 2


async def publish(path: Path = STATUS) -> None:
    metrics, records = await asyncio.gather(sample(), outputs())
    # A viewer may read during a write. Replace atomically on the same filesystem.
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps({**metrics, **records}, allow_nan=False, separators=(",", ":")), encoding="utf-8")
    os.replace(pending, path)


async def main() -> None:
    loop = asyncio.get_running_loop()
    while True:
        deadline = loop.time() + INTERVAL
        await publish()
        await asyncio.sleep(max(0, deadline - loop.time()))


if __name__ == "__main__":
    asyncio.run(main())
