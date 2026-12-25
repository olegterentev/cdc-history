"""Временный сервер PostgreSQL на loopback. Нужны initdb, postgres и pg_ctl."""
from pathlib import Path
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import psycopg

ROOT = Path(__file__).resolve().parent


def command(*args):
    print(">", subprocess.list2cmdline([str(x) for x in args]), flush=True)
    return [str(x) for x in args]


def run():
    pg_bin = Path(sys.argv[1]).resolve()
    work = ROOT / "work"
    work.mkdir(exist_ok=True)
    lake = tempfile.mkdtemp(prefix="iceberg-", dir=work)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    password = secrets.token_hex(24)
    env = dict(os.environ, PGHOST="127.0.0.1", PGPORT=port, PGDATABASE="postgres",
               PGUSER="student", PGPASSWORD=password, LAKE_DIR=lake,
               PGCLIENTENCODING="UTF8", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    print("Lakehouse:", Path(lake).relative_to(ROOT))
    with tempfile.TemporaryDirectory(prefix="accounts-pg-") as tmp:
        data = Path(tmp) / "data"
        pwfile = Path(tmp) / "init.pw"
        pwfile.write_text(password + "\n", encoding="ascii")
        subprocess.run(command(pg_bin / "initdb", "-D", data, "-U", "student", "-E", "UTF8",
                               "--locale=C", "--auth=scram-sha-256", "--pwfile", pwfile), check=True)
        pwfile.unlink()
        server = subprocess.Popen(command(pg_bin / "postgres", "-D", data, "-h", "127.0.0.1",
                                          "-p", port, "-c", "wal_level=logical"))
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("PostgreSQL не запустился")
                try:
                    with psycopg.connect(host=env["PGHOST"], port=port, user="student",
                                         dbname="postgres", password=password, connect_timeout=2):
                        break
                except psycopg.OperationalError:
                    time.sleep(0.25)
            else:
                raise TimeoutError("Нет подключения к учебной базе")
            for attempt in (1, 2):
                print("Запуск", attempt, flush=True)
                subprocess.run(command(sys.executable, "-u", ROOT / "pipeline.py"), env=env, check=True)
        finally:
            if server.poll() is None:
                subprocess.run(command(pg_bin / "pg_ctl", "-D", data, "stop", "-m", "fast"), check=True)
                server.wait(timeout=30)


if __name__ == "__main__":
    run()
