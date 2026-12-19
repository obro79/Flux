import asyncio
import os
import signal
import sys
from contextlib import suppress

from services.lifecycle import run_service

COMMANDS = (
    ("services.ingestion.main",),
    ("services.consumer.main",),
    ("uvicorn", "services.api.main:app", "--reload"),
)
SHUTDOWN_SECONDS = 20


async def run_all() -> None:
    children = {}
    try:
        for command in COMMANDS:
            # Give Uvicorn's reload supervisor and its worker one process group.
            child = await asyncio.create_subprocess_exec(sys.executable, "-m", *command, start_new_session=True)
            children[asyncio.create_task(child.wait())] = (command[0], child)
        done, _ = await asyncio.wait(children, return_when=asyncio.FIRST_COMPLETED)
        first = next(iter(done))
        name, _ = children[first]
        raise RuntimeError(f"{name} exited unexpectedly with status {first.result()}")
    finally:
        if children:
            for _, child in children.values():
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGTERM)
            _, pending = await asyncio.wait(children, timeout=SHUTDOWN_SECONDS)
            for waiter in pending:
                _, child = children[waiter]
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
            await asyncio.gather(*children)


if __name__ == "__main__":
    run_service(run_all)
