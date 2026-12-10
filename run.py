#!/usr/bin/env python3
"""Run the study in an isolated, temporary PostgreSQL cluster and PgBouncer."""

import argparse
import os
import platform
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path

import psycopg
import pyarrow
from psycopg import sql
from psycopg import pq

from benchmark import measure, write_json
from dataset import get_data, load_data
from summarize import summarize

HERE = Path(__file__).resolve().parent


def capture(*command):
    return subprocess.check_output(command, text=True, stderr=subprocess.STDOUT).strip()


def executable(name, directory=None):
    value = shutil.which(name, path=str(directory) if directory else None)
    if value is None:
        raise RuntimeError(f"Cannot find {name}. Set PG_BINDIR or add it to PATH (see README).")
    return value


def unused_ports():
    with socket.socket() as postgres, socket.socket() as pool:
        for listener in (postgres, pool):
            listener.bind(("127.0.0.1", 0))
        return postgres.getsockname()[1], pool.getsockname()[1]


def stop_pool(process):
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


def wait_for_pool(process, dsn, logfile):
    for _ in range(60):
        if process.poll() is not None:
            break
        try:
            with psycopg.connect(**dsn) as conn:
                conn.execute("SELECT 1").fetchone()
            return
        except psycopg.OperationalError:
            time.sleep(0.1)
    raise RuntimeError("PgBouncer startup failed:\n" + logfile.read_text()[-4000:])


def hardware():
    if platform.system() == "Darwin":
        return {"cpu": capture("sysctl", "-n", "machdep.cpu.brand_string"),
                "ram_bytes": int(capture("sysctl", "-n", "hw.memsize")),
                "os_version": capture("sw_vers", "-productVersion"),
                "logical_cpus": os.cpu_count(), "machine": platform.machine()}
    cpu = platform.processor()
    if Path("/proc/cpuinfo").exists():
        models = [line.split(":", 1)[1].strip()
                  for line in Path("/proc/cpuinfo").read_text().splitlines()
                  if line.startswith("model name")]
        if models:
            cpu = models[0]
    page_bytes = os.sysconf("SC_PAGE_SIZE")
    pages = os.sysconf("SC_PHYS_PAGES")
    return {"cpu": cpu, "ram_bytes": page_bytes * pages, "os_version": platform.platform(),
            "logical_cpus": os.cpu_count(), "machine": platform.machine()}


def run(args, out, parquet):
    pg_bindir = os.getenv("PG_BINDIR")
    if pg_bindir is None:
        pg_bindir = capture(executable("pg_config"), "--bindir")
    initdb = executable("initdb", pg_bindir)
    pg_ctl = executable("pg_ctl", pg_bindir)
    pooler = executable("pgbouncer")
    db_port, pool_port = unused_ports()
    started = time.perf_counter()

    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="taxipg-", dir="/tmp")))
        data = root / "db"
        socket_dir = root / "socket"
        socket_dir.mkdir(mode=0o700)
        pg_log = root / "postgres.log"
        init_options = [
            initdb, "-D", str(data), "--username=taxi_admin", "--locale=C", "--encoding=UTF8",
            "--auth-local=trust", "--auth-host=scram-sha-256",
        ]
        subprocess.run(init_options, check=True, capture_output=True, text=True)
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"""
listen_addresses = '127.0.0.1'
port = {db_port}
unix_socket_directories = '{socket_dir}'
shared_buffers = '256MB'
max_connections = 64
timezone = 'America/New_York'
ssl = off
password_encryption = 'scram-sha-256'
""")
        stop = [pg_ctl, "-D", str(data), "-m", "immediate", "-w", "stop"]
        try:
            subprocess.run([pg_ctl, "-D", str(data), "-l", str(pg_log), "-w", "start"],
                           check=True, capture_output=True, text=True)
        except subprocess.CalledProcessError as exc:
            if (data / "postmaster.pid").exists():
                subprocess.run(stop, capture_output=True)
            log = pg_log.read_text()[-4000:] if pg_log.exists() else ""
            raise RuntimeError(f"Temporary PostgreSQL failed to start:\n{exc.stderr}\n{log}") from exc
        stack.callback(subprocess.run, stop, check=True, capture_output=True)
        admin_dsn = {"host": str(socket_dir), "port": db_port,
                     "user": "taxi_admin", "autocommit": True}
        monitor = stack.enter_context(psycopg.connect(dbname="postgres", **admin_dsn))
        monitor.execute("CREATE DATABASE taxi")
        admin = stack.enter_context(psycopg.connect(dbname="taxi", **admin_dsn))
        password = secrets.token_hex(16)
        admin.execute(sql.SQL("CREATE ROLE taxi_reader LOGIN PASSWORD {}").format(sql.Literal(password)))
        admin.execute("ALTER ROLE taxi_reader SET statement_timeout TO '30s'")
        meta, zone_counts = load_data(admin, parquet)
        write_json(out / "data_manifest.json", meta)
        admin.execute("GRANT SELECT ON taxi_trip TO taxi_reader")
        print(f"Loaded {meta['loaded_rows']:,} records across {len(zone_counts)} zones", flush=True)

        auth = root / "users.txt"
        auth.touch(mode=0o600)
        auth.write_text(f'"taxi_reader" "{password}"\n')
        pool_config = f"""[databases]
taxi = host=127.0.0.1 port={db_port} dbname=taxi

[pgbouncer]
listen_addr = 127.0.0.1
listen_port = {pool_port}
unix_socket_dir =
auth_type = scram-sha-256
auth_file = {auth}
pool_mode = transaction
default_pool_size = {max(args.concurrency)}
max_client_conn = 100
client_tls_sslmode = disable
server_tls_sslmode = disable
log_connections = 0
log_disconnections = 0
"""
        config_path = root / "pgbouncer.ini"
        config_path.write_text(pool_config)
        pool_log = root / "pgbouncer.log"
        log = stack.enter_context(pool_log.open("w"))
        pool = subprocess.Popen([pooler, str(config_path)], stdout=log, stderr=subprocess.STDOUT)
        stack.callback(stop_pool, pool)
        client = {
            "host": "127.0.0.1", "dbname": "taxi", "user": "taxi_reader", "password": password,
            "autocommit": True, "connect_timeout": 5, "sslmode": "disable", "gssencmode": "disable",
            "prepare_threshold": None,
        }
        dsns = {"direct": {**client, "port": db_port}, "pool": {**client, "port": pool_port}}
        wait_for_pool(pool, dsns["pool"], pool_log)

        settings = (
            "shared_buffers", "effective_cache_size", "work_mem", "max_connections",
            "max_parallel_workers", "max_parallel_workers_per_gather", "random_page_cost",
            "effective_io_concurrency", "password_encryption", "statement_timeout", "TimeZone",
            "server_encoding", "track_io_timing", "jit",
        )
        environment = {
            "started_local": datetime.now().astimezone().isoformat(),
            "os": platform.system(),
            "kernel": platform.release(),
            "hardware": hardware(),
            "python": platform.python_version(),
            "psycopg": psycopg.__version__,
            "psycopg_implementation": pq.__impl__,
            "client_libpq": pq.version(),
            "pyarrow": pyarrow.__version__,
            "pg_version": admin.execute("SELECT version()").fetchone()[0],
            "pgbouncer_version": capture(pooler, "--version"),
            "postgres_settings": {name: admin.execute(f"SHOW {name}").fetchone()[0]
                                  for name in settings},
            "pool_config": pool_config.replace(str(auth), "<temporary users file>"),
            "client_config": {key: val for key, val in client.items() if key != "password"},
            "reader_statement_timeout": "30s",
            "seed": args.seed,
            "blocks": args.blocks,
            "requests_per_trial": args.requests,
            "concurrency": args.concurrency,
            "warmup_requests_per_trial": args.warmup,
            "setup_wall_s": time.perf_counter() - started,
        }
        write_json(out / "environment.json", environment)
        measure(args, out, admin, monitor, dsns, zone_counts)

    summarize(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=HERE / "data")
    parser.add_argument("--out", type=Path, required=True, help="new directory for all measurements")
    parser.add_argument("--seed", type=int, default=20261119)
    parser.add_argument("--blocks", type=int, default=7)
    parser.add_argument("--requests", type=int, default=384)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 12])
    parser.add_argument("--warmup", type=int, default=48)
    args = parser.parse_args()
    if (not 1 <= args.blocks or not 1 <= min(args.concurrency)
            or max(args.concurrency) > min(args.requests, 32) or args.warmup < 1
            or len(set(args.concurrency)) != len(args.concurrency)):
        parser.error("use positive blocks/warmup, with distinct concurrency levels within 1..32 "
                     "and at least one request per worker")
    if os.geteuid() == 0:
        parser.error("run as an unprivileged user because PostgreSQL and PgBouncer cannot run as root")
    args.out.mkdir(parents=True, exist_ok=False)
    run(args, args.out, get_data(args.data))


if __name__ == "__main__":
    main()
