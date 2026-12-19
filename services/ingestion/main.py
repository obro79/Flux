import argparse
from functools import partial

from prometheus_client import start_http_server

from services.ingestion.exchanges import VENUES
from services.lifecycle import run_service, run_workers


async def main(metrics_host: str | None = None, metrics_port: int = 8001) -> None:
    adapters = {name: adapter() for name, adapter in VENUES.items()}
    if metrics_host is None:
        server, _ = start_http_server(metrics_port)
    else:
        server, _ = start_http_server(metrics_port, addr=metrics_host)
    try:
        await run_workers({name: adapter.run() for name, adapter in adapters.items()})
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Flux exchange ingestion.")
    parser.add_argument("--metrics-host", default="0.0.0.0")
    parser.add_argument("--metrics-port", type=int, default=8001)
    run_service(partial(main, **vars(parser.parse_args())))
