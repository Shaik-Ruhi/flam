#!/usr/bin/env python3
"""QueueCTL: a small, durable, multi-process command queue."""

from __future__ import annotations

import argparse
import json
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_DB = ".queuectl.db"
LEASE_SECONDS = 20
POLL_SECONDS = 0.2


def now() -> float:
    return time.time()


def iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def database_path() -> str:
    return os.environ.get("QUEUECTL_DB", DEFAULT_DB)


def connect() -> sqlite3.Connection:
    db = sqlite3.connect(database_path(), timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=10000")
    return db


def setup(db: sqlite3.Connection) -> None:
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            command TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('pending', 'processing', 'completed', 'failed', 'dead')),
            attempts INTEGER NOT NULL,
            max_retries INTEGER NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            available_at REAL NOT NULL,
            lease_until REAL,
            worker_id TEXT,
            last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available_at);
        CREATE INDEX IF NOT EXISTS jobs_lease ON jobs(state, lease_until);
        CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS workers (
            id TEXT PRIMARY KEY,
            pid INTEGER NOT NULL,
            started_at REAL NOT NULL,
            heartbeat_at REAL NOT NULL,
            stop_requested INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO config(key, value) VALUES ('max-retries', '3');
        INSERT OR IGNORE INTO config(key, value) VALUES ('backoff-base', '2');
        """
    )


def row_to_job(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"], "command": row["command"], "state": row["state"],
        "attempts": row["attempts"], "max_retries": row["max_retries"],
        "created_at": iso(row["created_at"]), "updated_at": iso(row["updated_at"]),
    }


def config_value(db: sqlite3.Connection, key: str) -> int:
    return int(db.execute("SELECT value FROM config WHERE key = ?", (key,)).fetchone()[0])


def recover_expired(db: sqlite3.Connection) -> int:
    timestamp = now()
    return db.execute(
        "UPDATE jobs SET state = 'pending', worker_id = NULL, lease_until = NULL, "
        "available_at = ?, updated_at = ? WHERE state = 'processing' AND lease_until < ?",
        (timestamp, timestamp, timestamp),
    ).rowcount


def remove_stale_workers(db: sqlite3.Connection) -> int:
    """A crash leaves a registration row; a live worker updates it every poll."""
    return db.execute("DELETE FROM workers WHERE heartbeat_at < ?", (now() - LEASE_SECONDS,)).rowcount


def claim_job(db: sqlite3.Connection, worker_id: str) -> sqlite3.Row | None:
    """Atomically claim one due job. BEGIN IMMEDIATE serializes writers across processes."""
    timestamp = now()
    db.execute("BEGIN IMMEDIATE")
    try:
        recover_expired(db)
        candidate = db.execute(
            "SELECT id FROM jobs WHERE state IN ('pending', 'failed') AND available_at <= ? "
            "ORDER BY created_at, id LIMIT 1", (timestamp,)
        ).fetchone()
        if candidate is None:
            db.execute("COMMIT")
            return None
        changed = db.execute(
            "UPDATE jobs SET state = 'processing', worker_id = ?, lease_until = ?, updated_at = ? "
            "WHERE id = ? AND state IN ('pending', 'failed') AND available_at <= ?",
            (worker_id, timestamp + LEASE_SECONDS, timestamp, candidate["id"], timestamp),
        ).rowcount
        if changed != 1:
            db.execute("ROLLBACK")
            return None
        job = db.execute("SELECT * FROM jobs WHERE id = ?", (candidate["id"],)).fetchone()
        db.execute("COMMIT")
        return job
    except BaseException:
        db.execute("ROLLBACK")
        raise


def renew_lease(worker_id: str, job_id: str, stop: threading.Event) -> None:
    db = connect()
    try:
        while not stop.wait(LEASE_SECONDS / 3):
            timestamp = now()
            db.execute("UPDATE jobs SET lease_until = ?, updated_at = ? WHERE id = ? AND state = 'processing' AND worker_id = ?",
                       (timestamp + LEASE_SECONDS, timestamp, job_id, worker_id))
            db.execute("UPDATE workers SET heartbeat_at = ? WHERE id = ?", (timestamp, worker_id))
    finally:
        db.close()


def finish_job(db: sqlite3.Connection, job: sqlite3.Row, worker_id: str, result: subprocess.CompletedProcess[str]) -> None:
    timestamp = now()
    attempts = job["attempts"] + 1
    if result.returncode == 0:
        db.execute("UPDATE jobs SET state = 'completed', attempts = ?, updated_at = ?, lease_until = NULL, worker_id = NULL "
                   "WHERE id = ? AND worker_id = ?", (attempts, timestamp, job["id"], worker_id))
        return
    error = (result.stderr or result.stdout or "command exited with %s" % result.returncode).strip()[:2000]
    if attempts >= job["max_retries"]:
        db.execute("UPDATE jobs SET state = 'dead', attempts = ?, updated_at = ?, lease_until = NULL, worker_id = NULL, last_error = ? "
                   "WHERE id = ? AND worker_id = ?", (attempts, timestamp, error, job["id"], worker_id))
        return
    base = config_value(db, "backoff-base")
    db.execute("UPDATE jobs SET state = 'failed', attempts = ?, available_at = ?, updated_at = ?, lease_until = NULL, "
               "worker_id = NULL, last_error = ? WHERE id = ? AND worker_id = ?",
               (attempts, timestamp + base ** attempts, timestamp, error, job["id"], worker_id))


class Worker:
    def __init__(self) -> None:
        self.id = str(uuid.uuid4())
        self.stop = threading.Event()

    def request_stop(self, *_: object) -> None:
        self.stop.set()

    def should_stop(self, db: sqlite3.Connection) -> bool:
        row = db.execute("SELECT stop_requested FROM workers WHERE id = ?", (self.id,)).fetchone()
        return self.stop.is_set() or row is None or bool(row[0])

    def run(self) -> None:
        db = connect()
        setup(db)
        remove_stale_workers(db)
        db.execute("INSERT INTO workers(id, pid, started_at, heartbeat_at, stop_requested) VALUES (?, ?, ?, ?, 0)",
                   (self.id, os.getpid(), now(), now()))
        signal.signal(signal.SIGINT, self.request_stop)
        signal.signal(signal.SIGTERM, self.request_stop)
        try:
            while not self.should_stop(db):
                db.execute("UPDATE workers SET heartbeat_at = ? WHERE id = ?", (now(), self.id))
                job = claim_job(db, self.id)
                if job is None:
                    time.sleep(POLL_SECONDS)
                    continue
                lease_stop = threading.Event()
                heartbeat = threading.Thread(target=renew_lease, args=(self.id, job["id"], lease_stop), daemon=True)
                heartbeat.start()
                try:
                    result = subprocess.run(job["command"], shell=True, text=True, capture_output=True)
                finally:
                    lease_stop.set()
                    heartbeat.join(timeout=1)
                finish_job(db, job, self.id, result)
        finally:
            db.execute("DELETE FROM workers WHERE id = ?", (self.id,))
            db.close()


def enqueue(args: argparse.Namespace) -> None:
    try:
        payload = json.loads(args.job)
        command = payload["command"]
    except (json.JSONDecodeError, KeyError, TypeError) as exc:
        raise SystemExit("enqueue expects JSON with a command field") from exc
    job_id = str(payload.get("id") or uuid.uuid4())
    db = connect(); setup(db)
    timestamp = now()
    max_retries = int(payload.get("max_retries", config_value(db, "max-retries")))
    try:
        db.execute("INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, available_at) "
                   "VALUES (?, ?, 'pending', 0, ?, ?, ?, ?)",
                   (job_id, command, max_retries, timestamp, timestamp, timestamp))
    except sqlite3.IntegrityError as exc:
        raise SystemExit("job id already exists: %s" % job_id) from exc
    finally:
        db.close()
    print(job_id)


def list_jobs(args: argparse.Namespace) -> None:
    db = connect(); setup(db); recover_expired(db)
    query, values = "SELECT * FROM jobs", []
    if args.state:
        query += " WHERE state = ?"; values.append(args.state)
    rows = db.execute(query + " ORDER BY created_at, id", values).fetchall(); db.close()
    jobs = [row_to_job(row) for row in rows]
    if args.json:
        print(json.dumps(jobs))
    else:
        for job in jobs:
            print("{id}\t{state}\tattempts={attempts}\t{command}".format(**job))


def status(_: argparse.Namespace) -> None:
    db = connect(); setup(db); recover_expired(db); remove_stale_workers(db)
    states = {row[0]: row[1] for row in db.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")}
    workers = db.execute("SELECT COUNT(*) FROM workers WHERE stop_requested = 0").fetchone()[0]; db.close()
    print(" ".join("%s=%s" % (state, states.get(state, 0)) for state in ("pending", "processing", "completed", "failed", "dead")))
    print("workers=%s" % workers)


def stop_workers(_: argparse.Namespace) -> None:
    db = connect(); setup(db); count = db.execute("UPDATE workers SET stop_requested = 1").rowcount; db.close()
    print("stop requested for %s worker(s)" % count)


def start_workers(args: argparse.Namespace) -> None:
    """Keep --count foreground while each actual worker remains its own OS process."""
    if args.count < 1:
        raise SystemExit("--count must be at least 1")
    if args.count == 1:
        Worker().run()
        return
    children = [
        subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "worker", "start", "--count", "1"])
        for _ in range(args.count)
    ]

    def stop_children(*_: object) -> None:
        for child in children:
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)

    signal.signal(signal.SIGINT, stop_children)
    signal.signal(signal.SIGTERM, stop_children)
    try:
        for child in children:
            child.wait()
    finally:
        stop_children()
        for child in children:
            child.wait()


def dlq_list(args: argparse.Namespace) -> None:
    args.state, args.json = "dead", getattr(args, "json", False)
    list_jobs(args)


def dlq_retry(args: argparse.Namespace) -> None:
    db = connect(); setup(db); timestamp = now()
    changed = db.execute("UPDATE jobs SET state = 'pending', attempts = 0, available_at = ?, updated_at = ?, "
                         "lease_until = NULL, worker_id = NULL, last_error = NULL WHERE id = ? AND state = 'dead'",
                         (timestamp, timestamp, args.id)).rowcount; db.close()
    if changed != 1:
        raise SystemExit("dead job not found: %s" % args.id)
    print(args.id)


def set_config(args: argparse.Namespace) -> None:
    if args.key not in ("max-retries", "backoff-base") or int(args.value) < 1:
        raise SystemExit("config accepts positive max-retries or backoff-base")
    db = connect(); setup(db); db.execute("UPDATE config SET value = ? WHERE key = ?", (str(int(args.value)), args.key)); db.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="queuectl")
    commands = parser.add_subparsers(dest="command", required=True)
    item = commands.add_parser("enqueue"); item.add_argument("job"); item.set_defaults(func=enqueue)
    item = commands.add_parser("list"); item.add_argument("--state", choices=("pending", "processing", "completed", "failed", "dead")); item.add_argument("--json", action="store_true"); item.set_defaults(func=list_jobs)
    item = commands.add_parser("status"); item.set_defaults(func=status)
    worker = commands.add_parser("worker").add_subparsers(dest="worker_command", required=True)
    item = worker.add_parser("start"); item.add_argument("--count", type=int, default=1); item.set_defaults(func=start_workers)
    item = worker.add_parser("stop"); item.set_defaults(func=stop_workers)
    dlq = commands.add_parser("dlq").add_subparsers(dest="dlq_command", required=True)
    item = dlq.add_parser("list"); item.add_argument("--json", action="store_true"); item.set_defaults(func=dlq_list)
    item = dlq.add_parser("retry"); item.add_argument("id"); item.set_defaults(func=dlq_retry)
    config = commands.add_parser("config").add_subparsers(dest="config_command", required=True)
    item = config.add_parser("set"); item.add_argument("key"); item.add_argument("value"); item.set_defaults(func=set_config)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
