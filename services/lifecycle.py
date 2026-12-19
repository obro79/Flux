"""Lifecycle for long-running command-line services."""

import asyncio
import signal
from collections.abc import Callable, Coroutine


async def run_workers(workers: dict[str, Coroutine]) -> None:
    """Cancel sibling workers on failure, including an unexpected normal return."""
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(worker, name=name) for name, worker in workers.items()]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        first = next(iter(done))
        raise RuntimeError(f"{first.get_name()} stopped unexpectedly")


async def _serve(main: Callable[[], Coroutine]) -> None:
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(main())
    stopping = False

    def stop() -> None:
        nonlocal stopping
        # Repeated signals must not interrupt the workers' cleanup callbacks.
        if not stopping:
            stopping = True
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop)
    try:
        await task
    except asyncio.CancelledError:
        if not stopping:
            raise
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def run_service(main: Callable[[], Coroutine]) -> None:
    try:
        asyncio.run(_serve(main))
    except KeyboardInterrupt:
        pass
