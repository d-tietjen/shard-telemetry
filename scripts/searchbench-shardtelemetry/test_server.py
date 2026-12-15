"""Check the server configuration used to reproduce a bounded SearchBench run."""

import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest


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
