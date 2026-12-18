"""Own one empty-directory reader for the duration of a single first/repeat pair."""
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time

import s3_client
from stream import digest, line


START = Path(__file__).resolve().with_name("start")
READ_ONLY = b"telemetry archive is read-only."
MAX_FLUSH_SECONDS = 86400


def wait_ready(child, log, port, timeout):
    end = time.monotonic() + timeout
    while (remaining := end - time.monotonic()) > 0:
        if child.poll() is not None:
            raise RuntimeError("fresh reader exited before readiness")
        try:
            with closing(HTTPConnection("127.0.0.1", port, timeout=min(1, remaining))) as conn:
                conn.request("GET", "/ready")
                with conn.getresponse() as response:
                    if response.status == 200:
                        # The server binds its own listeners before reporting the archive mode.
                        with log.open("rb") as source:
                            if READ_ONLY not in source.read(65536) or child.poll() is not None:
                                raise RuntimeError("expected a live read-only archive")
                        return
        except (HTTPException, OSError):
            pass
        time.sleep(min(.05, remaining))
    raise TimeoutError("fresh reader did not become ready")


def stop(child, timeout, *, completed):
    if child.poll() is not None:
        if completed:
            raise RuntimeError("fresh reader exited during collection")
        return
    child.terminate()
    try:
        if child.wait(timeout=timeout) and completed:
            raise RuntimeError("fresh reader shutdown failed")
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()
        raise TimeoutError("fresh reader shutdown timed out") from None


def verify_capture(capture, expected):
    """Require a complete read-only client trace, including startup and shutdown."""
    with capture.open("rb") as source:
        stats = s3_client.summarize(source, expected)["client_attempts"]
    if set(stats) - {"GET", "HEAD", "LIST"} or not stats.get("GET", {}).get("ok"):
        raise ValueError("expected a successful S3 read and no writer operations")


@contextmanager
def fresh_reader(q, output, timeout):
    """Keep startup, shutdown and the complete client capture outside query timers."""
    if not os.environ.get("ST_S3_BUCKET") or not os.environ.get("ST_MAX_RAM_BYTES"):
        raise ValueError("fresh readers require an S3 archive and a memory cap")
    flush = int(os.environ.get("ST_FLUSH_TIMEOUT_SECONDS") or "600")
    if not 1 <= flush <= MAX_FLUSH_SECONDS:
        raise ValueError("invalid reader flush timeout")
    capture = output.resolve() / f"Q{q:02d}.s3.jsonl"
    profile = os.environ.get("SEARCHBENCH_READ_PROFILE", "0")
    if profile not in ("0", "1") or "ST_S3_READ_OBSERVATIONS" in os.environ:
        raise ValueError("let the fresh reader manage trace paths with SEARCHBENCH_READ_PROFILE")
    profile_pair = profile == "1" and q != 0
    trace = capture.with_name(f"Q{q:02d}.reads.jsonl")
    summary = capture.with_name(f"Q{q:02d}.profile.json")
    if capture.exists() or (profile_pair and (trace.exists() or summary.exists())):
        raise FileExistsError("expected a new reader capture")
    with TemporaryDirectory(dir=output) as work:
        log = Path(work) / "server.log"
        env = dict(os.environ, ST_ENGINE_DATA_DIR=work, ST_S3_CLIENT_OBSERVATIONS=str(capture),
                   ST_BINARY=str(Path(os.environ["ST_BINARY"]).resolve(strict=True)))
        if profile_pair:
            env["ST_S3_READ_OBSERVATIONS"] = str(trace)
        with log.open("xb") as stream:
            completed = False
            start = time.monotonic_ns()
            child = subprocess.Popen([START, "--foreground"], env=env, stdin=subprocess.DEVNULL,
                                     stdout=stream, stderr=subprocess.STDOUT)
            try:
                wait_ready(child, log, int(env["ST_HTTP_PORT"]), timeout)
                receipt = {"ready_ns": time.monotonic_ns() - start}
                yield receipt
                completed = True
            finally:
                closing_at = time.monotonic_ns()
                stop(child, flush + 10, completed=completed)
            receipt["shutdown_ns"] = time.monotonic_ns() - closing_at
    receipt["s3_sha256"] = digest(capture)
    verify_capture(capture, receipt["s3_sha256"])
    if profile_pair:
        import read_profile
        with capture.open("rb") as client, trace.open("rb") as timings:
            report = read_profile.summarize(client, timings, receipt["s3_sha256"], digest(trace))
        with summary.open("xb") as out:
            out.write(line(report))
