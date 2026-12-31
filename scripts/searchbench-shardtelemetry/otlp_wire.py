"""Optional per-exchange HTTP counts for the original single-sender load."""
from contextlib import closing, contextmanager
from hashlib import sha256
import http.client
import io
import os
import time

import stream


class ReplyBytes(io.RawIOBase):
    """Account for every read before buffering can hide it on an exception."""

    def __init__(self, raw, exchange):
        self.raw = raw
        self.exchange = exchange

    def readable(self):
        return True

    def readinto(self, buffer):
        count = self.raw.readinto(buffer)
        if count:
            self.exchange.received += count
        return count

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


class ReplyReader(io.BufferedReader):
    def readline(self, limit=-1):
        data = super().readline(limit)
        if not data.endswith(b"\n"):
            raise http.client.IncompleteRead(b"")
        return data


class Exchange(http.client.HTTPConnection):
    """One POST per connection. Keep counters outside the response lifetime."""

    sent = received = response_body_bytes = 0

    def send(self, data):
        # Our serializer submits only bytes. sendall cannot report a short write.
        if self.sock is None:
            self.connect()
        remaining = memoryview(data)
        deadline = time.monotonic() + self.timeout
        while remaining:
            count = self.sock.send(remaining)
            if not count:
                raise ConnectionError("short HTTP write")
            self.sent += count
            remaining = remaining[count:]
            if remaining:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise TimeoutError("HTTP write deadline exceeded")
                self.sock.settimeout(left)
        self.sock.settimeout(self.timeout)

    def response_class(self, sock, *args, **kwargs):
        # HTTPResponse asks for one binary file. Keep parsing and buffering
        # local to this connection, even if getresponse immediately closes it.
        return http.client.HTTPResponse(self, *args, **kwargs)

    def makefile(self, mode):
        return ReplyReader(ReplyBytes(self.sock.makefile(mode, buffering=0), self))


def post(host, port, timeout, wire, request_bytes=None):
    if wire is None:
        return closing(http.client.HTTPConnection(host, port, timeout=timeout))
    return wire.exchange(host, port, timeout, request_bytes)


class Wire:
    def __init__(self, file, identity):
        self.file = file
        self.identity = identity
        self.count = 0
        self.digest = sha256()

    @contextmanager
    def exchange(self, host, port, timeout, request_bytes):
        payload = request_bytes is not None
        connection = Exchange(host, port, timeout=timeout)
        failed = True
        try:
            with closing(connection):
                yield connection
            failed = False
        finally:
            row = dict(kind="wire", operation="OTLP" if payload else "HTTP",
                       phase="ingest" if payload else "flush", component="payload" if payload else "control",
                       sent_bytes=connection.sent, received_bytes=connection.received,
                       failed=failed, retry=False, billable_request=False, billable_transfer_bytes=0,
                       useful_bytes=request_bytes if payload and not failed else 0)
            if not failed:
                row.update(request_body_bytes=request_bytes or 0, response_body_bytes=connection.response_body_bytes)
            data = stream.line(row)
            self.file.write(data)
            self.digest.update(data)
            self.count += 1

    def finish(self, receipt):
        self.file.write(stream.line(dict(kind="wire_end", records=self.count, sha256=self.digest.hexdigest(),
                                         receipt_sha256=sha256(receipt.encode()).hexdigest(), **self.identity)))


@contextmanager
def recording(host, workers, inputs):
    path = os.environ.get("ST_OTLP_OBSERVATIONS")
    if path is None:
        yield None
        return
    run = os.environ.get("ST_RUN_ID", "")
    bucket = os.environ.get("ST_S3_BUCKET", "")
    prefix = os.environ.get("ST_S3_PREFIX", "")
    if (workers != 1 or host not in ("127.0.0.1", "::1") or not bucket or not run.strip()
            or len(run) > 256 or any(p in ("", ".", "..") for p in prefix.split("/"))):
        raise ValueError("HTTP counts require one loopback sender, ST_RUN_ID and an isolated S3 scope")
    identity = dict(run_sha256=sha256(run.encode()).hexdigest(),
                    scope_sha256=sha256(bucket.encode() + b"\0" + prefix.encode()).hexdigest(),
                    source_id=stream.source_identity(stream.identify(inputs)))
    with open(path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as file:
        yield Wire(file, identity)
