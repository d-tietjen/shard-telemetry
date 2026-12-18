"""Check the server configuration used to reproduce a bounded SearchBench run."""

import json
import os
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fresh_reader import fresh_reader
from stream import digest


HERE = Path(__file__).resolve().parent


class ServerTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.data = self.root / "data"
        self.env = {
            "PATH": os.environ["PATH"],
            "ST_BINARY": str(self.root / "server"),
            "ST_CPU_SET": str(min(os.sched_getaffinity(0))),
            "ST_ENGINE_DATA_DIR": str(self.root),
            "ST_TOKEN_FILE": str(self.root / "token"),
            "ST_HTTP_PORT": "32100",
            "ST_OTLP_PORT": "34318",
            "ST_TENANT": "benchmark",
            "ST_SHARDS": "1",
            "ST_RUNTIME_WORKERS": "1",
        }

    def arguments(self, **options):
        # Capture the real startup command without opening listeners or a store.
        binary = Path(self.env["ST_BINARY"])
        binary.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        binary.chmod(0o700)
        subprocess.run(
            ["bash", "-c", 'source ./start; wait "$!"'],
            cwd=HERE, env={**self.env, **options}, check=True,
        )
        return (self.root / "server.log").read_text().splitlines()

    def test_local_budget_uses_a_directory_tier(self):
        args = self.arguments(ST_MAX_RAM_BYTES="2147483648")
        self.assertNotIn("--insecure-development-mode", args)
        self.assertEqual(args[args.index("--auth-token-file") + 1], self.env["ST_TOKEN_FILE"])
        self.assertEqual(args[args.index("--max-ram-bytes") + 1], "2147483648")
        self.assertEqual(args[args.index("--data-directory") + 1], str(self.data / "server"))
        self.assertEqual(args[args.index("--object-store-directory") + 1], str(self.data / "objects"))
        self.assertNotIn("--object-store-s3-bucket", args)

    def test_bounded_install_refuses_to_erase_an_existing_run(self):
        self.data.mkdir()
        marker = self.data / "existing"
        marker.touch()
        result = subprocess.run(
            ["./install"], cwd=HERE, capture_output=True,
            env={**self.env, "ST_MAX_RAM_BYTES": "2147483648", "ST_TOKEN": "fixture"},
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(marker.exists())

    def test_default_install_preserves_bounded_server_and_objects(self):
        state = self.data / "server" / "state"
        pack = self.data / "objects" / "pack"
        for file in (state, pack):
            file.parent.mkdir(parents=True)
            file.touch()
        result = subprocess.run(
            ["./install"], cwd=HERE, capture_output=True,
            env={**self.env, "ST_TOKEN": "fixture"},
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(state.is_file())
        self.assertTrue(pack.is_file())

    def test_default_install_recreates_development_data(self):
        self.data.mkdir()
        prior = self.data / "development"
        prior.touch()
        subprocess.run(
            ["./install"], cwd=HERE, check=True, env={**self.env, "ST_TOKEN": "fixture"},
        )
        self.assertTrue(self.data.is_dir())
        self.assertFalse(prior.exists())

    def test_default_development_run_keeps_its_original_layout(self):
        args = self.arguments()
        self.assertIn("--insecure-development-mode", args)
        self.assertEqual(args[args.index("--data-directory") + 1], str(self.data))
        self.assertNotIn("--max-ram-bytes", args)
        self.assertNotIn("--object-store-directory", args)

    def test_s3_budget_keeps_the_bound_prefix_and_deadline(self):
        args = self.arguments(
            ST_S3_BUCKET="example", ST_S3_PREFIX="trial", ST_S3_REGION="us-east-1",
            ST_MAX_RAM_BYTES="2147483648", SEARCHBENCH_COLD_TIMEOUT="300",
        )
        self.assertEqual(args[args.index("--data-directory") + 1], str(self.data))
        self.assertEqual(args[args.index("--object-store-s3-prefix") + 1], "trial")
        self.assertEqual(args[args.index("--max-ram-bytes") + 1], "2147483648")
        self.assertEqual(args[args.index("--query-timeout-seconds") + 1], "305")
        self.assertNotIn("--object-store-directory", args)

    def reader_environment(self):
        # Exercise the real foreground launcher and shutdown handling on loopback.
        binary = Path(self.env["ST_BINARY"])
        binary.write_text("""#!/usr/bin/env python3
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import signal
import sys

class Ready(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path == '/ready' else 404)
        self.end_headers()

def finish(*_):
    Path(os.environ['ST_S3_CLIENT_OBSERVATIONS']).write_text(os.environ['RECORDS'])
    if 'ST_S3_READ_OBSERVATIONS' in os.environ:
        Path(os.environ['ST_S3_READ_OBSERVATIONS']).write_text(os.environ['TRACE'])
    sys.exit(0)

assert not Path(sys.argv[sys.argv.index('--data-directory') + 1]).exists()
signal.signal(signal.SIGTERM, finish)
with HTTPServer(('127.0.0.1', int(os.environ['ST_HTTP_PORT'])), Ready) as server:
    print(os.environ['MODE'], flush=True)
    server.serve_forever()
""")
        binary.chmod(0o700)
        attempt = dict(kind="s3_client", index=1, operation="GET", retry=False, status=200,
                       submitted_body_bytes=0, polled_body_bytes=5, outcome="ok", body="complete")
        closed = dict(kind="s3_client_end", records=1)
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            http = str(port.getsockname()[1])
        return dict(self.env, ST_S3_BUCKET="example", ST_S3_PREFIX="trial", ST_S3_REGION="us-east-1",
                    ST_MAX_RAM_BYTES="2147483648", ST_HTTP_PORT=http, ST_FLUSH_TIMEOUT_SECONDS="1",
                    MODE="telemetry archive is read-only.", RECORDS=json.dumps(attempt) + "\n" + json.dumps(closed) + "\n")

    def test_foreground_reader_uses_an_empty_root_and_closes_capture_on_exit(self):
        env = self.reader_environment()
        row, end = map(json.loads, env["RECORDS"].splitlines())
        env["RECORDS"] = "".join(json.dumps(record) + "\n" for record in (
            dict(row, operation="LIST"), dict(row, index=2), dict(end, records=2)))
        output = self.root / "pairs"
        output.mkdir()
        self.data.mkdir()
        for q in (1, 2):
            capture = output / f"Q{q:02d}.s3.jsonl"
            with patch.dict(os.environ, env, clear=True), fresh_reader(q, output, 5) as receipt:
                self.assertGreater(receipt["ready_ns"], 0)
                self.assertFalse(capture.exists())
                self.assertEqual(sum(file.is_dir() for file in output.iterdir()), 1)
            self.assertEqual(receipt["s3_sha256"], digest(capture))
            self.assertGreater(receipt["shutdown_ns"], 0)
            self.assertFalse(any(file.is_dir() for file in output.iterdir()))
        self.assertTrue(self.data.is_dir())
        self.assertFalse((self.root / "pid").exists())

    def test_optional_profiles_use_distinct_files_without_changing_pair_receipts(self):
        from test_read_profile import encoded, pair

        ledger, trace = pair()
        env = dict(self.reader_environment(), SEARCHBENCH_READ_PROFILE="1",
                   RECORDS=encoded(ledger).decode(), TRACE=encoded(trace).decode())
        with patch.dict(os.environ, env, clear=True):
            for q in (0, 1, 2):
                with fresh_reader(q, self.root, 5) as receipt:
                    self.assertFalse((self.root / f"Q{q:02d}.profile.json").exists())
                self.assertEqual(set(receipt), {"ready_ns", "shutdown_ns", "s3_sha256"})
                if q:
                    report = json.loads((self.root / f"Q{q:02d}.profile.json").read_bytes())
                    self.assertEqual(report["client_sha256"], receipt["s3_sha256"])
                    self.assertEqual(report["trace_sha256"], digest(self.root / f"Q{q:02d}.reads.jsonl"))
            self.assertFalse((self.root / "Q00.reads.jsonl").exists())
            with patch.dict(os.environ, ST_S3_READ_OBSERVATIONS="collision"):
                with self.assertRaises(ValueError), fresh_reader(3, self.root, 5):
                    self.fail("trace file names must be managed by the fresh reader")
            (self.root / "Q04.reads.jsonl").touch()
            with self.assertRaises(FileExistsError), fresh_reader(4, self.root, 5):
                self.fail("existing trace cannot be replaced")

    def test_fresh_reader_rejects_writable_and_incomplete_runs(self):
        env = self.reader_environment()
        for q, (options, error) in enumerate((
                ({"MODE": "writer"}, RuntimeError),
                ({"RECORDS": env["RECORDS"].splitlines()[0] + "\n"}, ValueError),
                ({"RECORDS": env["RECORDS"].replace("GET", "HEAD")}, ValueError),
                ({"RECORDS": env["RECORDS"].replace("GET", "LIST")}, ValueError),
                ({"RECORDS": env["RECORDS"].replace("GET", "PUT")}, ValueError)), 1):
            with self.subTest(q=q), patch.dict(os.environ, {**env, **options}, clear=True):
                with self.assertRaises(error), fresh_reader(q, self.root, 5):
                    self.assertNotEqual(q, 1, "writable reader reached query phase")
                self.assertFalse(any(file.is_dir() for file in self.root.iterdir()))

    def test_failed_start_preserves_original_error_without_entering_query_phase(self):
        env = self.reader_environment()
        del env["ST_S3_REGION"]
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(RuntimeError, "before readiness"), fresh_reader(1, self.root, 5):
                self.fail("reader failed to start")

    def test_interruption_reaps_child_and_preserves_capture(self):
        env = self.reader_environment()
        capture = self.root / "Q07.s3.jsonl"
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaises(SystemExit), fresh_reader(7, self.root, 5):
                raise SystemExit(143)
            self.assertEqual(capture.read_text(), env["RECORDS"])
            self.assertFalse(any(file.is_dir() for file in self.root.iterdir()))
            with self.assertRaises(FileExistsError), fresh_reader(7, self.root, 5):
                self.fail("reader should not reuse a previous capture")
