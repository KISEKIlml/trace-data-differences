"""Exercise the actual detach, fetch and restart protocol against an isolated command."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from trace_onesql import OneSQL
from trace_queue import Ready, TraceQueue

CLI = r"""
import json, sys
from pathlib import Path
root = Path(__file__).parent
args = sys.argv[1:]
assert args[0] == 'onesql' and args[args.index('--region') + 1] == 'west'
assert '--no-progress' in args and args[args.index('--format') + 1] == 'json'
with (root / 'calls').open('a') as log:
    print(json.dumps(args), file=log)
mode = (root / 'mode').read_text().strip()
qid = '7' * 32
if '--detach' in args:
    assert args[args.index('--engine') + 1] == 'PRESTO'
    assert Path(args[args.index('--file') + 1]).read_text() == 'SELECT 1 AS n'
    if mode == 'limited':
        (root / 'mode').write_text('success')
        print('错误：OneSQL error 429: CONCURRENT_LIMIT_EXCEEDED', file=sys.stderr)
        sys.exit(1)
    if mode == 'ambiguous':
        print('connection reset by peer', file=sys.stderr)
        sys.exit(1)
    if mode == 'reject':
        print('错误：OneSQL error 403: No valid privileges. (PERMISSION_DENIED)', file=sys.stderr)
        sys.exit(1)
    print(json.dumps({'queryId': qid}))
    sys.exit(0)
assert args[1:3] == ['fetch', qid]
if mode == 'timeout':
    print('gateway query remains running', file=sys.stderr)
    sys.exit(2)
if mode == 'malformed':
    print('[')
    sys.exit(0)
if mode == 'truncated':
    print('result truncated', file=sys.stderr)
if mode == 'terminal':
    print('错误：query failed: backend execution failed', file=sys.stderr)
    sys.exit(1)
print('[{"n":"1"}]')
"""


class LocalCommand(OneSQL):
    def __init__(self, root):
        self.command = [sys.executable, "-B", str(root / "fake.py")]
        self.identity = self.executor()

    def executor(self):
        return "offline-command"


class TransportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "fake.py").write_text(CLI)
        self.mode = self.root / "mode"
        self.mode.write_text("success")
        self.request = Ready("test", "west", "SELECT 1 AS n", "authorized", "version")
        self.key = "west", "test"

    def queue(self):
        return TraceQueue(self.root, LocalCommand(self.root), poll=0.005)

    def calls(self):
        return ["submit" if "--detach" in line else "fetch"
                for line in (self.root / "calls").read_text().splitlines()]

    def test_cli_receipt_survives_process_exit_before_local_qid_commit(self):
        code = """
from pathlib import Path
from test_transport import *
import os
class ExitAfterReceipt(LocalCommand):
    def submit(self, *args, **kwargs):
        super().submit(*args, **kwargs)
        os._exit(79)
root=Path(sys.argv[1])
TraceQueue(root, ExitAfterReceipt(root)).dispatch([Ready("test","west","SELECT 1 AS n","authorized","version")])
"""
        child = subprocess.run([sys.executable, "-B", "-c", code, str(self.root)], cwd=SCRIPTS.parent / "tests", timeout=10)
        self.assertEqual(child.returncode, 79)
        result = self.queue().resume()[self.key]
        self.assertTrue(result["success"])
        self.assertEqual(result["queryId"], "7" * 32)
        self.assertEqual(self.calls(), ["submit", "fetch"])

    def test_timeout_truncation_and_malformed_payload_only_refetch(self):
        for mode in ("timeout", "truncated", "malformed"):
            self.mode.write_text(mode)
            pending = self.queue().dispatch([self.request])[self.key]
            self.assertEqual(pending["phase"], "paused")
            self.assertEqual(pending["queryId"], "7" * 32)
            self.assertFalse((self.root / "sql/test.west.json").exists())
        self.mode.write_text("success")
        receipt = self.queue().resume()[self.key]
        self.assertEqual(self.queue().rows(receipt), [{"n": "1"}])
        self.assertEqual(self.calls(), ["submit"] + ["fetch"] * 4)

    def test_ambiguous_submit_only_resumes_after_gateway_confirmation(self):
        self.mode.write_text("ambiguous")
        result = self.queue().dispatch([self.request])[self.key]
        self.assertEqual(result["phase"], "unknown")
        self.queue().resume()
        self.assertEqual(self.calls(), ["submit"])
        self.queue().reconcile(result["execution"], query_id="7" * 32)
        self.assertTrue(self.queue().resume()[self.key]["success"])
        self.assertEqual(self.calls(), ["submit", "fetch"])

    def test_known_429_retries_a_rejected_request_only(self):
        self.mode.write_text("limited")
        with patch("trace_onesql.time.sleep"):
            self.assertTrue(self.queue().dispatch([self.request], workers=1)[self.key]["success"])
        self.assertEqual(self.calls(), ["submit", "submit", "fetch"])

    def test_permission_rejection_has_no_fictitious_query_id(self):
        self.mode.write_text("reject")
        receipt = self.queue().dispatch([self.request])[self.key]
        self.assertFalse(receipt["success"])
        self.assertIsNone(receipt["queryId"])
        self.assertIn("PERMISSION_DENIED", receipt["error"])
        self.assertEqual(self.calls(), ["submit"])

    def test_terminal_failure_remains_traceable(self):
        self.mode.write_text("terminal")
        receipt = self.queue().dispatch([self.request])[self.key]
        self.assertFalse(receipt["success"])
        self.assertEqual(receipt["queryId"], "7" * 32)
        self.assertEqual(self.queue().resume(), {})
        self.assertEqual(self.calls(), ["submit", "fetch"])
