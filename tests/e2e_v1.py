"""Relay E2E Test Suite v1.

Reusable end-to-end verification suite for Relay's durable workflow submission,
queue reconciliation, and WAL-backed worker execution pipeline.
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "worker"))

import db  # noqa: E402
import main as worker_main  # noqa: E402
import redis_client  # noqa: E402


GATEWAY_HOST = os.getenv("RELAY_GATEWAY_HOST", "localhost")
GATEWAY_PORT = int(os.getenv("RELAY_GATEWAY_PORT", "8080"))
GATEWAY_URL = f"http://{GATEWAY_HOST}:{GATEWAY_PORT}"


def is_port_open(host, port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((host, port)) == 0


class RelayE2ETestSuiteV1(unittest.TestCase):
    """End-to-end test suite (v1) for the Relay execution runtime."""

    gateway_proc = None
    gateway_bin = None
    conn = None

    @classmethod
    def setUpClass(cls):
        cls.conn = db.connect()
        cls.conn.autocommit = True

        if not is_port_open(GATEWAY_HOST, GATEWAY_PORT):
            fd, cls.gateway_bin = tempfile.mkstemp(prefix="relay-gateway-v1-")
            os.close(fd)
            subprocess.run(
                ["go", "build", "-o", cls.gateway_bin, "./gateway/cmd/server"],
                cwd=REPO_ROOT,
                check=True,
            )
            cls.gateway_proc = subprocess.Popen(
                [cls.gateway_bin],
                cwd=REPO_ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            cls._wait_for_gateway()

    @classmethod
    def tearDownClass(cls):
        if cls.gateway_proc is not None:
            cls.gateway_proc.terminate()
            try:
                cls.gateway_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                cls.gateway_proc.kill()
        if cls.gateway_bin and os.path.exists(cls.gateway_bin):
            os.remove(cls.gateway_bin)
        if cls.conn is not None:
            cls.conn.close()

    @classmethod
    def _wait_for_gateway(cls, timeout_sec=10):
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            try:
                req = urllib.request.Request(f"{GATEWAY_URL}/health", method="GET")
                with urllib.request.urlopen(req, timeout=2) as resp:
                    if resp.status == 200:
                        return
            except Exception:
                time.sleep(0.25)
        raise RuntimeError("Relay gateway did not become healthy in time")

    def http_json(self, method, path, payload=None):
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"{GATEWAY_URL}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def count_stream_tasks(self, workflow_id, task_key):
        messages = redis_client.client.xrange(redis_client.STREAM_NAME, "-", "+")
        return sum(
            1
            for _, values in messages
            if values.get("workflow_id") == workflow_id
            and values.get("task_key") == task_key
        )

    def get_workflow_row(self, workflow_id):
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, queue_status, current_step, idempotency_key
                FROM workflows
                WHERE id = %s
                """,
                (workflow_id,),
            )
            return cur.fetchone()

    def test_01_workflow_submission_and_idempotency(self):
        """Submitting a workflow persists state, queues once, and deduplicates retries."""
        idem_key = f"v1-submit-{uuid.uuid4().hex[:10]}"
        payload = {
            "idempotency_key": idem_key,
            "max_tokens": 5000,
            "secret_ref": "vault://secrets/v1-test",
            "task": {
                "goal": "Provision staging database and verify readiness",
                "prompt": "Execute deterministic v1 check",
                "params": {"environment": "staging"},
            },
        }

        status_code, created = self.http_json("POST", "/v1/workflows/execute", payload)
        self.assertEqual(status_code, 202)
        workflow_id = created["workflow_id"]
        self.assertEqual(created["status"], "PENDING")
        self.assertEqual(created["queue_status"], "QUEUED")

        # Duplicate submission with identical idempotency_key must return original workflow
        dup_status, duplicate = self.http_json("POST", "/v1/workflows/execute", payload)
        self.assertEqual(dup_status, 202)
        self.assertEqual(duplicate["workflow_id"], workflow_id)
        self.assertEqual(self.count_stream_tasks(workflow_id, idem_key), 1)

        # GET /v1/workflows/{id} returns persisted snapshot
        get_status, fetched = self.http_json("GET", f"/v1/workflows/{workflow_id}")
        self.assertEqual(get_status, 200)
        self.assertEqual(fetched["workflow_id"], workflow_id)
        self.assertEqual(fetched["idempotency_key"], idem_key)

    def _insert_pending_workflow(self, goal, idem_key):
        workflow_id = str(uuid.uuid4())
        task_payload = json.dumps({"goal": goal, "params": {"suite": "v1"}})
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO workflows (
                    id, status, queue_status, current_step,
                    max_tokens, task_payload, secret_ref, idempotency_key
                )
                VALUES (%s, 'PENDING', 'PENDING', 1, 5000, %s, 'vault://v1', %s)
                """,
                (workflow_id, task_payload, idem_key),
            )
        return workflow_id

    def _wait_for_queue_status(self, workflow_id, expected="QUEUED", timeout_sec=8):
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            row = self.get_workflow_row(workflow_id)
            if row and row[1] == expected:
                return row
            time.sleep(0.4)
        self.fail(f"Workflow {workflow_id} did not reach queue_status={expected}")

    def test_02_queue_reconciler_publishes_missing_task(self):
        """A PENDING workflow missing from Redis is published and marked QUEUED."""
        idem_key = f"v1-reconcile-missing-{uuid.uuid4().hex[:10]}"
        workflow_id = self._insert_pending_workflow(
            "Reconcile workflow missing from Redis",
            idem_key,
        )
        self.assertEqual(self.count_stream_tasks(workflow_id, idem_key), 0)

        row = self._wait_for_queue_status(workflow_id, "QUEUED")
        self.assertEqual(row[1], "QUEUED")
        self.assertEqual(self.count_stream_tasks(workflow_id, idem_key), 1)

    def test_03_queue_reconciler_repairs_already_queued_task(self):
        """A PENDING workflow already in Redis is repaired to QUEUED without duplication."""
        idem_key = f"v1-reconcile-repair-{uuid.uuid4().hex[:10]}"
        workflow_id = self._insert_pending_workflow(
            "Reconcile workflow already present in Redis",
            idem_key,
        )
        redis_client.client.xadd(
            redis_client.STREAM_NAME,
            {"workflow_id": workflow_id, "task_key": idem_key},
        )
        self.assertEqual(self.count_stream_tasks(workflow_id, idem_key), 1)

        row = self._wait_for_queue_status(workflow_id, "QUEUED")
        self.assertEqual(row[1], "QUEUED")
        self.assertEqual(self.count_stream_tasks(workflow_id, idem_key), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
