"""Run one disposable Flux stack in an isolated, non-root Linux sandbox."""

import base64
import ctypes
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from services.products import PRODUCTS

HOST = "127.0.0.1"
BROKER = f"{HOST}:19192"
PYTHON = sys.executable


def configure(root: Path) -> Path:
    kafka = Path(os.environ.get("KAFKA_HOME", "/opt/kafka"))
    os.environ.update(
        DATABASE_URL=f"postgresql://flux@{HOST}:15532/postgres",
        REDIS_URL=f"redis://{HOST}:16479",
        KAFKA_BOOTSTRAP_SERVERS=BROKER,
        KAFKA_PARTITIONS="1",  # One worker of each group. More partitions would only cost memory.
        SUPPORTED_EXCHANGES="coinbase,kraken,bitstamp,bitfinex",
        SUPPORTED_PRODUCTS=",".join(PRODUCTS),
        DEMO_FALLBACK_ENABLED="false",
        PYTHON_DOTENV_DISABLED="1",
        PYTHONUNBUFFERED="1",
        KAFKA_HEAP_OPTS="-Xms128m -Xmx512m",
        KAFKA_JVM_PERFORMANCE_OPTS="-XX:ActiveProcessorCount=2 -XX:TieredStopAtLevel=1 -XX:+UseSerialGC",
        KAFKA_JMX_OPTS="-Djava.net.preferIPv4Stack=true",
        KAFKA_LOG4J_OPTS=f"-Dlog4j2.configurationFile={kafka}/config/tools-log4j2.yaml",
        LOG_DIR=str(root),
        EXTRA_ARGS="-name kafkaServer",
    )
    os.environ.pop("JMX_PORT", None)
    (root / "server.properties").write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={HOST}:19193
listeners=PLAINTEXT://{BROKER},CONTROLLER://{HOST}:19193
advertised.listeners=PLAINTEXT://{BROKER}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={root}/kraft
num.partitions=1
offsets.topic.num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
log.segment.bytes=8388608
log.retention.bytes=67108864
log.retention.check.interval.ms=60000
""")
    return kafka / "bin"


def listening(port: int) -> bool:
    try:
        with socket.create_connection((HOST, port), timeout=0.2):
            return True
    except OSError:
        return False


def stop(children):
    for name, child in children.items():
        if child.poll() is None:
            child.send_signal(signal.SIGINT if name == "postgres" else signal.SIGTERM)
    deadline = time.monotonic() + 5
    for child in children.values():
        try:
            child.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def main() -> None:
    if sys.platform != "linux" or os.geteuid() == 0:
        raise RuntimeError("Launch the observatory as a non-root Linux sandbox user")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix="flux-", dir="/tmp"))
    kafka = configure(root)
    config = root / "server.properties"
    children = {}
    stopping = False
    parent = os.getpid()
    libc = ctypes.CDLL(None)

    def shutdown(*_):
        nonlocal stopping
        stopping = True

    def watch_parent():
        # This supervisor stays single-threaded. Cover SIGKILL and the fork/prctl race.
        if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != parent:  # PR_SET_PDEATHSIG
            os._exit(1)

    def start(name, *args):
        with (root / f"{name}.log").open("wb") as log:
            children[name] = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=None if name == "observer" else log,
                stderr=None if name == "observer" else log,
                preexec_fn=watch_parent,
            )

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, shutdown)

    cluster = base64.urlsafe_b64encode(b"F" + secrets.token_bytes(15)).decode().rstrip("=")
    try:
        start("observer", PYTHON, "-m", "services.observatory.publish")
        start("format", kafka / "kafka-storage.sh", "format", "--standalone", "-t", cluster, "-c", config)
        start(
            "initdb", "initdb", "-D", root / "pg", "-U", "flux", "-A", "trust", "--locale=C", "-E", "UTF8", "--no-sync"
        )
        start(
            "redis",
            "redis-server",
            "--bind",
            HOST,
            "--port",
            "16479",
            "--dir",
            root,
            "--save",
            "",
            "--appendonly",
            "no",
        )
        start(
            "api",
            PYTHON,
            "-m",
            "uvicorn",
            "services.api.main:app",
            "--host",
            HOST,
            "--port",
            "18100",
            "--no-proxy-headers",
            "--no-access-log",
        )
        deadline = time.monotonic() + 60
        while not stopping:
            for name, child in list(children.items()):
                code = child.poll()
                if code is None:
                    continue
                if code or name not in ("format", "initdb"):
                    raise RuntimeError(f"{name} exited with status {code}. Private logs in {root}")
                del children[name]
                if name == "format":
                    start("kafka", kafka / "kafka-server-start.sh", config)
                else:
                    start(
                        "postgres",
                        "postgres",
                        "-D",
                        root / "pg",
                        "-h",
                        HOST,
                        "-k",
                        "",
                        "-p",
                        "15532",
                        "-c",
                        "shared_buffers=64MB",
                        "-c",
                        "max_wal_size=128MB",
                    )
            if "ingestion" not in children:
                if time.monotonic() > deadline:
                    raise TimeoutError(f"Local dependencies unavailable. Private logs in {root}")
                if "kafka" in children and "postgres" in children and all(map(listening, (19192, 15532, 16479))):
                    start(
                        "ingestion",
                        PYTHON,
                        "-m",
                        "services.ingestion.main",
                        "--metrics-host",
                        HOST,
                        "--metrics-port",
                        "18101",
                    )
                    for port, role in enumerate(("candles", "quotes", "indicators"), 18102):
                        start(
                            role,
                            PYTHON,
                            "-m",
                            "services.consumer.main",
                            "--role",
                            role,
                            "--metrics-host",
                            HOST,
                            "--metrics-port",
                            str(port),
                        )
            time.sleep(0.5 if "ingestion" in children else 0.05)
    finally:
        stop(children)


if __name__ == "__main__":
    main()
