"""Check the identity recorded by SearchBench even for releases without --version."""

import hashlib
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest


class VersionTest(unittest.TestCase):
    def invoke(self, binary):
        return subprocess.run(
            [str(Path(__file__).with_name("version"))],
            env={"PATH": os.environ["PATH"], "ST_BINARY": str(binary)},
            capture_output=True,
            text=True,
        )

    def test_use_reported_version(self):
        with TemporaryDirectory() as root:
            binary = Path(root) / "server"
            binary.write_text('#!/bin/sh\n[ "$1" = --version ] && echo "ShardTelemetry 1.2.3"\n')
            binary.chmod(0o700)
            result = self.invoke(binary)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "ShardTelemetry 1.2.3\n")

    def test_fingerprint_the_executable_when_version_is_unavailable(self):
        with TemporaryDirectory() as root:
            binary = Path(root) / "server with spaces"
            for script in ("echo usage && exit 2", "exit 0"):
                with self.subTest(script=script):
                    binary.write_text(f"#!/bin/sh\n{script}\n")
                    binary.chmod(0o700)
                    result = self.invoke(binary)
                    self.assertEqual(result.returncode, 0)
                    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
                    self.assertEqual(result.stdout, f"ShardTelemetry sha256:{digest}\n")

    def test_missing_server_has_no_version(self):
        with TemporaryDirectory() as root:
            result = self.invoke(Path(root) / "missing")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
