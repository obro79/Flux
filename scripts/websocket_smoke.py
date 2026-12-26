"""Test live WebSocket delivery and shared Redis reads against disposable loopback services."""

import argparse
import asyncio
import http.client
import json
import logging
import multiprocessing
import os
import socket
import time
from contextlib import asynccontextmanager
from urllib.parse import urlsplit
from uuid import uuid4

import redis.asyncio as redis
import uvicorn
from prometheus_client.parser import text_string_to_metric_families
from psycopg2.extensions import make_dsn, parse_dsn
from websockets.asyncio.client import connect

HOST = "127.0.0.1"


def local_database(url):
    params = parse_dsn(url)
    if params.get("host") != HOST or params.keys() - {"host", "port", "user", "password", "dbname"}:
        raise ValueError("Use a simple PostgreSQL URL on 127.0.0.1")
    return make_dsn(**params, hostaddr=HOST, connect_timeout=5)


def validate_redis_url(url):
    parts = urlsplit(url)
    if parts.scheme != "redis" or parts.hostname != HOST or parts.query or parts.fragment:
        raise ValueError("Use a redis://127.0.0.1 URL without query parameters")
    return url


def local_redis(url):
    return redis.from_url(validate_redis_url(url), socket_timeout=3, socket_connect_timeout=3)


class ServerErrorFlag(logging.Handler):
    """Uvicorn catches and logs ASGI exceptions even if clients receive all frames."""

    def __init__(self, event):
        super().__init__(logging.ERROR)
        self.event = event

    def emit(self, record):
        self.event.set()


def serve(listener, env, server_error):
    os.environ.update(env)
    config = uvicorn.Config("services.api.main:app", lifespan="on", log_level="warning", access_log=False)
    logging.getLogger("uvicorn.error").addHandler(ServerErrorFlag(server_error))
    uvicorn.Server(config).run(sockets=[listener])


def scrape(port):
    conn = http.client.HTTPConnection(HOST, port, timeout=2)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Metrics returned {response.status}")
        return {
            sample.name.removeprefix("flux_ws_"): int(sample.value)
            for family in text_string_to_metric_families(response.read().decode())
            for sample in family.samples
            if sample.name.startswith("flux_ws_") and not sample.name.endswith("_created")
        }
    finally:
        conn.close()


async def observed(port, clients):
    async with asyncio.timeout(10):
        while True:
            metrics = await asyncio.to_thread(scrape, port)
            if metrics["poll_errors_total"]:
                raise RuntimeError(f"Polling failed: {metrics}")
            if metrics["subscribers"] == clients and metrics["pollers"] == int(clients > 0):
                return metrics
            await asyncio.sleep(0.025)


@asynccontextmanager
async def api(env):
    with socket.socket() as listener:
        listener.bind((HOST, 0))
        port = listener.getsockname()[1]
        context = multiprocessing.get_context("spawn")
        server_error = context.Event()
        process = context.Process(target=serve, args=(listener, env, server_error))
        process.start()
    try:
        async with asyncio.timeout(20):
            while process.is_alive():
                try:
                    await observed(port, 0)
                    break
                except (ConnectionRefusedError, TimeoutError):  # The socket listens before the app has started.
                    await asyncio.sleep(0.05)
            else:
                raise RuntimeError("Uvicorn exited before startup")
        yield port
    finally:
        if process.is_alive():
            process.terminate()
        process.join(5)
        if process.is_alive():
            process.kill()
            process.join()
            raise RuntimeError("Uvicorn shutdown timed out")
    if server_error.is_set():
        raise RuntimeError("Uvicorn logged an error during the smoke test. See server stderr.")


async def watch(uri, ready):
    async with connect(uri, proxy=None, close_timeout=2) as ws:
        if json.loads(await ws.recv()).get("price") != 100:
            raise RuntimeError("Missing initial price")
        ready.set()
        async for frame in ws:
            if json.loads(frame).get("price") == 101:
                return 1
        raise RuntimeError("Connection closed before update")


async def exercise(port, db, product, clients):
    uri = f"ws://{HOST}:{port}/crypto/{product}?exchange=demo"
    windows, watchers = [], []
    async with asyncio.timeout(30), asyncio.TaskGroup() as group:
        for count in sorted({1, clients}):
            ready = [asyncio.Event() for _ in range(count - len(watchers))]
            watchers.extend(group.create_task(watch(uri, event)) for event in ready)
            await asyncio.gather(*(event.wait() for event in ready))
            before = await observed(port, count)
            start = time.monotonic()
            await asyncio.sleep(0.5)
            after = await observed(port, count)
            elapsed = time.monotonic() - start
            reads = after["polls_total"] - before["polls_total"]
            if not 1 <= reads <= elapsed / 0.05 + 2:
                raise RuntimeError(f"Unexpected read count: {reads} in {elapsed}s")
            windows.append(dict(clients=count, pollers=after["pollers"], reads=reads, seconds=round(elapsed, 4)))
        start = time.monotonic()
        if not await db.set(f"crypto:demo:{product}:price", 101, xx=True, ex=120):
            raise RuntimeError("Temporary price key expired")
    elapsed = time.monotonic() - start
    cleanup = await observed(port, 0)
    return {
        "clients": clients,
        "delivered": sum(task.result() for task in watchers),
        "update_through_client_close_ms": round(elapsed * 1000, 2),
        "windows": windows,
        "after_disconnect": cleanup,
        "scope": "Loopback, one process and market. Reads are MGET attempts from API metrics. No Kafka or WAN.",
    }


async def run(args):
    dsn = local_database(args.database_url)
    product = f"SMOKE-{uuid4().hex}"
    key = f"crypto:demo:{product}:price"
    env = dict(DATABASE_URL=dsn, REDIS_URL=args.redis_url, SUPPORTED_PRODUCTS=product, SUPPORTED_EXCHANGES="demo")
    async with local_redis(args.redis_url) as db, api(env) as port:
        if not await db.set(key, 100, nx=True, ex=120):
            raise RuntimeError("Temporary key already exists")
        try:
            return await exercise(port, db, product, args.clients)
        finally:
            await db.delete(key)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379")
    parser.add_argument("--database-url", default="postgresql://postgres:postgres@127.0.0.1:5432/postgres")
    args = parser.parse_args()
    if args.clients < 1:
        parser.error("--clients must be positive")
    print(json.dumps(asyncio.run(run(args)), indent=2))
