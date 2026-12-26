import argparse
from functools import partial

from prometheus_client import start_http_server

from services.consumer.indicator_consumer import IndicatorEngineConsumer
from services.consumer.raw_consumer import RawConsumer
from services.consumer.ticker_consumer import TickerConsumer
from services.lifecycle import run_service, run_workers
from services.topics import ensure_topics


async def main(role: str = "all", metrics_host: str = "0.0.0.0", metrics_port: int = 8002) -> None:
    factories = {
        "candles": TickerConsumer,
        "quotes": RawConsumer,
        "indicators": IndicatorEngineConsumer,
    }
    workers = {name: factories[name]() for name in (factories if role == "all" else [role])}
    # The candles listener gates API startup after the writer initializes the schema.
    server, _ = start_http_server(metrics_port, addr=metrics_host)
    try:
        # A worker that asks for a missing topic makes Kafka create it, with the broker's number of partitions.
        await ensure_topics()
        await run_workers({name: worker.run() for name, worker in workers.items()})
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run one Flux consumer role or the combined local worker.")
    parser.add_argument("--role", choices=("candles", "quotes", "indicators", "all"), default="all")
    parser.add_argument("--metrics-host", default="0.0.0.0")
    parser.add_argument("--metrics-port", type=int, default=8002)
    run_service(partial(main, **vars(parser.parse_args())))
