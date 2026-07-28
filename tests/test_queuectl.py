import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLI = [sys.executable, str(ROOT / "queuectl.py")]


class QueueCtlTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.env = {**os.environ, "QUEUECTL_DB": str(Path(self.temp.name) / "queue.db")}
        self.workers = []

    def tearDown(self):
        for worker in self.workers:
            if worker.poll() is None:
                worker.send_signal(signal.SIGTERM)
                worker.wait(timeout=5)
        self.temp.cleanup()

    def cli(self, *args):
        return subprocess.run(CLI + list(args), env=self.env, text=True, capture_output=True, check=True)

    def start(self):
        worker = subprocess.Popen(CLI + ["worker", "start"], env=self.env)
        self.workers.append(worker)
        return worker

    def wait_for(self, state, count=1, timeout=8):
        end = time.time() + timeout
        while time.time() < end:
            jobs = json.loads(self.cli("list", "--state", state, "--json").stdout)
            if len(jobs) == count:
                return jobs
            time.sleep(.1)
        self.fail("jobs did not reach %s" % state)

    def test_job_completes(self):
        self.cli("enqueue", '{"id":"one","command":"echo ok"}')
        self.start()
        self.assertEqual(self.wait_for("completed")[0]["id"], "one")

    def test_failure_retries_then_dlq(self):
        self.cli("config", "set", "backoff-base", "1")
        self.cli("enqueue", '{"id":"bad","command":"exit 7","max_retries":2}')
        self.start()
        job = self.wait_for("dead", timeout=5)[0]
        self.assertEqual(job["attempts"], 2)

    def test_parallel_workers_execute_every_job_once(self):
        for number in range(10):
            self.cli("enqueue", json.dumps({"id": str(number), "command": "echo ok"}))
        self.start(); self.start()
        jobs = self.wait_for("completed", count=10)
        self.assertEqual(len({job["id"] for job in jobs}), 10)

    def test_expired_lease_is_recovered(self):
        self.cli("enqueue", '{"id":"crash","command":"python -c \\"import time; time.sleep(1)\\""}')
        first = self.start()
        self.wait_for("processing")
        first.kill(); first.wait(timeout=3)
        self.workers.remove(first)
        self.start()
        self.assertEqual(self.wait_for("completed", timeout=25)[0]["id"], "crash")


if __name__ == "__main__":
    unittest.main()
