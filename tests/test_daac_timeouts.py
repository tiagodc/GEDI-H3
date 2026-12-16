"""Tests for earthaccess HTTP timeout injection.

Verifies that `_install_request_timeouts` patches `SessionWithHeaderRedirection`
so that:

1. Calls without explicit `timeout=` get the injected default tuple.
2. Calls with explicit `timeout=` (e.g. earthaccess's 1s token probe) are
   preserved.
3. The patch is idempotent — repeat installs with the same values do not
   re-wrap; differing values re-install.
4. `is_retryable_error` recognizes `requests.exceptions.Timeout` so the
   download retry loop in `_download_with_retry` actually fires when a
   stalled CloudFront edge socket finally raises.
5. End-to-end against a stalling localhost server, a real read times out
   inside the injected window instead of blocking forever — the actual
   regression that motivated this patch.
6. A connection that trickles, which never trips the read timeout, is dropped
   by the minimum-speed check, its partial file removed, and retried.
"""
import os
import socket
import threading
import time

import pytest
import requests


@pytest.fixture
def reset_timeout_patch():
    """Strip any timeout patch from SessionWithHeaderRedirection both before
    and after each test, so cross-test ordering can't poison the class state.

    The full pytest suite imports gh3builder/daac in several places, and any
    indirect ``_install_request_timeouts()`` call leaves the class patched
    globally. Without an explicit pre-test wipe, ``_install_request_timeouts``
    short-circuits as a no-op (idempotent on matching values) and our fake
    ``request`` swap in the assertion tests never gets wrapped.
    """
    from earthaccess.auth import SessionWithHeaderRedirection as S

    def wipe():
        # Restore inheritance by stripping any override from the class —
        # do NOT trust ``_gh3_original_request`` here, because in tests
        # that also use monkeypatch, the saved original may be a stale
        # fake (monkeypatch tears down first, then this fixture runs).
        # ``type.__dict__`` is a mappingproxy (read-only), so we must use
        # ``delattr`` and gate it on ``in S.__dict__`` to skip inherited
        # attributes.
        for attr in ('request', '_gh3_original_request', '_gh3_timeouts_installed', '_gh3_min_speed'):
            if attr in S.__dict__:
                delattr(S, attr)

    wipe()
    yield
    wipe()


def _capture_request_kwargs():
    """Return (capture_list, fake_request_callable).

    The fake replaces SessionWithHeaderRedirection.request before timeout
    installation, so we observe what kwargs the wrapper forwards.
    """
    captures = []

    def fake(self, method, url, **kwargs):
        captures.append(dict(method=method, url=url, **kwargs))
        # Mimic a successful response object minimally — only what tests check.
        return object()

    return captures, fake


def test_default_timeout_injected(reset_timeout_patch, monkeypatch):
    """Without explicit timeout, the wrapper injects (60, 300)."""
    from earthaccess.auth import SessionWithHeaderRedirection as S
    from gedih3.daac import _install_request_timeouts

    captures, fake = _capture_request_kwargs()
    monkeypatch.setattr(S, 'request', fake, raising=False)

    _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)

    sess = S('urs.earthdata.nasa.gov')
    sess.get('https://example.invalid/granule.h5', stream=True)

    assert len(captures) == 1
    assert captures[0]['timeout'] == (60.0, 300.0)


def test_explicit_timeout_preserved(reset_timeout_patch, monkeypatch):
    """earthaccess's 1s token probe must not be clobbered."""
    from earthaccess.auth import SessionWithHeaderRedirection as S
    from gedih3.daac import _install_request_timeouts

    captures, fake = _capture_request_kwargs()
    monkeypatch.setattr(S, 'request', fake, raising=False)

    _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)

    sess = S('urs.earthdata.nasa.gov')
    sess.get('https://urs.earthdata.nasa.gov/api/users/tokens', timeout=1)

    assert captures[0]['timeout'] == 1


def test_explicit_tuple_timeout_preserved(reset_timeout_patch, monkeypatch):
    """A caller passing an explicit (c, r) tuple must override the default."""
    from earthaccess.auth import SessionWithHeaderRedirection as S
    from gedih3.daac import _install_request_timeouts

    captures, fake = _capture_request_kwargs()
    monkeypatch.setattr(S, 'request', fake, raising=False)

    _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)

    sess = S('urs.earthdata.nasa.gov')
    sess.get('https://example.invalid/foo', timeout=(5, 10))

    assert captures[0]['timeout'] == (5, 10)


def test_install_is_idempotent(reset_timeout_patch):
    """Re-installing with the same values must not re-wrap."""
    from earthaccess.auth import SessionWithHeaderRedirection as S
    from gedih3.daac import _install_request_timeouts

    v1 = _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)
    wrapped_once = S.request
    v2 = _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)
    wrapped_twice = S.request

    assert v1 == v2 == (60.0, 300.0)
    assert wrapped_once is wrapped_twice  # no re-wrap


def test_install_reinstalls_on_value_change(reset_timeout_patch):
    """Different values overwrite the previous wrapper."""
    from earthaccess.auth import SessionWithHeaderRedirection as S
    from gedih3.daac import _install_request_timeouts

    _install_request_timeouts(connect_timeout=60.0, read_timeout=300.0)
    new_vals = _install_request_timeouts(connect_timeout=30.0, read_timeout=120.0)
    assert new_vals == (30.0, 120.0)
    assert S._gh3_timeouts_installed == (30.0, 120.0)


def test_env_vars_respected(reset_timeout_patch, monkeypatch):
    monkeypatch.setenv('GH3_DOWNLOAD_CONNECT_TIMEOUT', '15')
    monkeypatch.setenv('GH3_DOWNLOAD_READ_TIMEOUT', '90')

    from gedih3.daac import _install_request_timeouts

    vals = _install_request_timeouts()
    assert vals == (15.0, 90.0)


def test_requests_timeout_is_retryable():
    """is_retryable_error must catch requests.exceptions.Timeout directly,
    so the _download_with_retry loop fires when the injected timeout pops."""
    from gedih3.exceptions import is_retryable_error

    assert is_retryable_error(requests.exceptions.ReadTimeout("Read timed out"))
    assert is_retryable_error(requests.exceptions.ConnectTimeout("Connect timed out"))
    # requests.ConnectionError != builtin ConnectionError — must still match.
    assert is_retryable_error(
        requests.exceptions.ConnectionError("Connection aborted")
    )


# ---------------------------------------------------------------------------
# End-to-end: real socket-level read-timeout against a local stalling server.
# This is the regression test for the CloudFront CLOSE-WAIT zombie scenario
# the patch is meant to fix.
# ---------------------------------------------------------------------------


class _StallingTCPServer(threading.Thread):
    """Accept one connection, send an HTTP header + partial body, then sleep.

    Mimics the dead-edge symptom: bytes flow briefly, then the socket goes
    silent without sending FIN. Without an injected read timeout, the
    client's recv() blocks forever; with one, ReadTimeout fires.
    """
    def __init__(self):
        super().__init__(daemon=True)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(('127.0.0.1', 0))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        # Name must not be `_stop` — that shadows `threading.Thread._stop`,
        # which `Thread.join()` invokes internally on Py3.12.
        self._stop_event = threading.Event()

    def run(self):
        try:
            conn, _ = self.sock.accept()
            # Read the request line + headers far enough to unblock client send.
            conn.recv(4096)
            # Send a valid HTTP response header claiming a large body, then
            # stream a single byte and stall. Client read() will block.
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Length: 1000000\r\n"
                b"Content-Type: application/octet-stream\r\n"
                b"\r\n"
                b"X"
            )
            # Hold connection open without sending more bytes.
            while not self._stop_event.wait(0.5):
                pass
            conn.close()
        finally:
            self.sock.close()

    def stop(self):
        self._stop_event.set()


def test_end_to_end_read_timeout_fires(reset_timeout_patch):
    """A stalled stream raises a retryable error inside the injected window.

    Note: `requests` re-wraps urllib3's `ReadTimeoutError` as
    `requests.exceptions.ConnectionError` when it fires inside `iter_content`
    (see requests.models.iter_content). Either flavor is fine — both are
    recognized by `is_retryable_error` and trigger `_download_with_retry`.
    """
    from gedih3.exceptions import is_retryable_error
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    # Short read timeout so the test is fast. Connect can stay generous.
    _install_request_timeouts(connect_timeout=5.0, read_timeout=2.0)

    server = _StallingTCPServer()
    server.start()
    try:
        sess = SessionWithHeaderRedirection('urs.earthdata.nasa.gov')
        start = time.monotonic()
        raised = None
        try:
            with sess.get(f'http://127.0.0.1:{server.port}/x', stream=True) as r:
                # Force a body read — this is where _download_file blocks.
                for _chunk in r.iter_content(chunk_size=1024 * 1024):
                    pass
        except Exception as e:
            raised = e
        elapsed = time.monotonic() - start
    finally:
        server.stop()
        server.join(timeout=5)

    # An exception must have been raised (no infinite block).
    assert raised is not None, "stalled stream did not raise — patch is not active"
    # The error class must be retryable, so `_download_with_retry` actually fires.
    assert is_retryable_error(raised), (
        f"injected timeout fired but is_retryable_error rejected it: "
        f"{type(raised).__name__}: {raised}"
    )
    # And it must have fired inside the injected window (2s read + slack).
    assert elapsed < 10.0, f"timeout did not fire in expected window: {elapsed:.1f}s"


def test_end_to_end_no_timeout_blocks(reset_timeout_patch):
    """Sanity check: without the patch, the same stall blocks past the
    short test budget. Confirms the bug exists and the patch is the fix."""
    from earthaccess.auth import SessionWithHeaderRedirection

    # Ensure no patch is installed (fixture restores at the end).
    assert not hasattr(SessionWithHeaderRedirection, '_gh3_timeouts_installed')

    server = _StallingTCPServer()
    server.start()
    try:
        sess = SessionWithHeaderRedirection('urs.earthdata.nasa.gov')

        result = {'raised': False, 'elapsed': None}

        def do_request():
            start = time.monotonic()
            try:
                with sess.get(
                    f'http://127.0.0.1:{server.port}/x', stream=True
                ) as r:
                    for _chunk in r.iter_content(chunk_size=1024 * 1024):
                        pass
                result['raised'] = False
            except Exception:
                result['raised'] = True
            result['elapsed'] = time.monotonic() - start

        t = threading.Thread(target=do_request, daemon=True)
        t.start()
        t.join(timeout=3.0)

        # Without the patch, the request thread is still blocked — the
        # stalling server holds it open with no timeout to free it.
        assert t.is_alive(), (
            "Expected request to still be blocked without timeout patch; "
            f"got elapsed={result['elapsed']}, raised={result['raised']}"
        )
    finally:
        server.stop()
        server.join(timeout=5)
        # Don't wait for the leaked request thread — server.stop() unblocks it.


# ---------------------------------------------------------------------------
# Trickling connections: every byte restarts the read timeout, so only the
# minimum-speed check can end them. Driven through earthaccess's own
# _download_file, whose retries and temp-file handling are part of the contract.
# ---------------------------------------------------------------------------


class _Server(threading.Thread):
    """Serve every connection with ``respond(conn)``; count the connections."""
    def __init__(self, respond):
        super().__init__(daemon=True)
        self.respond = respond
        self.connections = 0
        self.sock = socket.create_server(('127.0.0.1', 0))
        self.url = f'http://127.0.0.1:{self.sock.getsockname()[1]}/granule.h5'

    def run(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.connections += 1
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        with conn:
            try:
                conn.recv(65536)
                self.respond(conn)
            except OSError:
                pass  # client hung up


@pytest.fixture
def serve():
    servers = []

    def start(respond):
        server = _Server(respond)
        server.start()
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.sock.close()


def _trickle(conn):
    """Headers, some data, then one byte every 50 ms: never silent.

    Stops after 60 s so that a regression fails a test instead of hanging it.
    """
    conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 10000000\r\n\r\n" + b"x" * 100_000)
    for _ in range(1200):
        time.sleep(0.05)
        conn.sendall(b"x")


@pytest.fixture
def download(reset_timeout_patch, monkeypatch, tmp_path):
    """Run _download_with_retry on a URL through the real earthaccess store."""
    import earthaccess
    from earthaccess.auth import Auth
    from earthaccess.store import Store
    from gedih3.daac import _download_with_retry

    auth = Auth()
    auth.authenticated = True
    auth.token = {'access_token': 'test'}
    store = Store.__new__(Store)  # skip the network probes in __init__
    store.auth = auth
    store.thread_locals = threading.local()
    monkeypatch.setattr(store, 'get_requests_session', lambda *a, **k: auth.get_session(), raising=False)
    monkeypatch.setattr(earthaccess, '__auth__', auth)
    monkeypatch.setattr(
        earthaccess, 'download',
        lambda granule, odir, **kw: [store._download_file(granule.data_links()[0], tmp_path)],
    )
    monkeypatch.setenv('GH3_DOWNLOAD_READ_TIMEOUT', '1')

    def run(url, **kwargs):
        granule = type('Granule', (), {'data_links': lambda self: [url]})()
        return _download_with_retry(granule, str(tmp_path), **kwargs)

    return run


def test_trickling_download_is_dropped_and_cleaned_up(download, serve, tmp_path):
    from gedih3.exceptions import GediDownloadError

    server = serve(_trickle)
    outcome = {}

    def run():
        try:
            download(server.url, max_attempts=1)
        except Exception as e:
            outcome['error'] = e

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout=40)

    assert not t.is_alive(), "trickling download never ended"
    assert isinstance(outcome['error'], GediDownloadError)
    assert 'below the minimum' in str(outcome['error'])
    assert server.connections > 1, "the dropped download was not retried"
    assert list(tmp_path.iterdir()) == [], "partial file left behind"


def test_download_recovers_after_a_trickle(download, serve):
    body = os.urandom(3_000_000)

    def respond(conn):
        if server.connections == 1:
            _trickle(conn)
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body)

    server = serve(respond)
    start = time.monotonic()
    path = download(server.url)
    assert time.monotonic() - start < 30, "waited for the trickle to end by itself"
    with open(path, 'rb') as f:
        assert f.read() == body
    assert server.connections == 2


def test_slow_download_above_the_minimum_completes(download, serve):
    """Slower than one window in total, but never below the limit."""
    body = os.urandom(300_000)

    def respond(conn):
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body))
        for i in range(0, len(body), 10_000):
            conn.sendall(body[i:i + 10_000])
            time.sleep(0.1)

    server = serve(respond)
    path = download(server.url)
    with open(path, 'rb') as f:
        assert f.read() == body
    assert server.connections == 1


@pytest.mark.parametrize('encoding', ['chunked', 'gzip'])
def test_min_speed_stream_decodes_like_urllib3(reset_timeout_patch, serve, encoding):
    import gzip
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    body = os.urandom(50_000) * 5

    def respond(conn):
        if encoding == 'chunked':
            conn.sendall(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            for i in range(0, len(body), 7_000):
                part = body[i:i + 7_000]
                conn.sendall(b"%x\r\n" % len(part) + part + b"\r\n")
            conn.sendall(b"0\r\n\r\n")
        else:
            packed = gzip.compress(body)
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n"
                         b"Content-Length: %d\r\n\r\n" % len(packed) + packed)

    _install_request_timeouts(connect_timeout=5.0, read_timeout=5.0)
    with SessionWithHeaderRedirection('urs.earthdata.nasa.gov').get(serve(respond).url, stream=True) as r:
        chunks = list(r.iter_content(chunk_size=100_000))
    assert b''.join(chunks) == body
    assert max(len(c) for c in chunks) <= 100_000


def test_min_speed_stream_drops_a_trickling_gzip_body(reset_timeout_patch, serve):
    import gzip
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    packed = gzip.compress(b"".join(b"%d," % i for i in range(60_000)))

    def respond(conn):
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n" % len(packed))
        for i in range(600):
            conn.sendall(packed[i:i + 1])
            time.sleep(0.05)

    _install_request_timeouts(connect_timeout=5.0, read_timeout=1.0)
    with SessionWithHeaderRedirection('urs.earthdata.nasa.gov').get(serve(respond).url, stream=True) as r:
        with pytest.raises(TimeoutError, match='below the minimum'):
            list(r.iter_content(chunk_size=100_000))


def test_min_speed_stream_accepts_no_chunk_size(reset_timeout_patch, serve):
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    body = os.urandom(200_000)
    server = serve(lambda conn: conn.sendall(
        b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % len(body) + body))
    _install_request_timeouts(connect_timeout=5.0, read_timeout=5.0)
    with SessionWithHeaderRedirection('urs.earthdata.nasa.gov').get(server.url, stream=True) as r:
        assert b''.join(r.iter_content(chunk_size=None)) == body


def test_invalid_min_speed_fails_at_install(reset_timeout_patch, monkeypatch):
    from gedih3.daac import _install_request_timeouts

    monkeypatch.setenv('GH3_DOWNLOAD_MIN_SPEED', 'fast')
    with pytest.raises(ValueError):
        _install_request_timeouts(connect_timeout=5.0, read_timeout=5.0)


def test_min_speed_stream_rejects_a_truncated_body(reset_timeout_patch, serve):
    """A connection closed early must not pass for a complete download."""
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    server = serve(lambda conn: conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" + b"x" * 10))
    _install_request_timeouts(connect_timeout=5.0, read_timeout=5.0)
    with SessionWithHeaderRedirection('urs.earthdata.nasa.gov').get(server.url, stream=True) as r:
        with pytest.raises(requests.exceptions.ChunkedEncodingError):
            list(r.iter_content(chunk_size=100_000))


def test_min_speed_zero_turns_the_check_off(reset_timeout_patch, serve, monkeypatch):
    from earthaccess.auth import SessionWithHeaderRedirection
    from gedih3.daac import _install_request_timeouts

    monkeypatch.setenv('GH3_DOWNLOAD_MIN_SPEED', '0')
    _install_request_timeouts(connect_timeout=5.0, read_timeout=0.5)

    def respond(conn):
        conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 30\r\n\r\n")
        for _ in range(30):
            conn.sendall(b"x")
            time.sleep(0.05)

    with SessionWithHeaderRedirection('urs.earthdata.nasa.gov').get(serve(respond).url, stream=True) as r:
        assert r.content == b"x" * 30
