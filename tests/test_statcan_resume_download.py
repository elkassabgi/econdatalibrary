"""statcan._download RESUMES a zip whose 200 body breaks mid-stream (2026-12-09).

Measured that morning: www150 cut the 2,167,822,588-byte zip of cube 12100176 at 1,077,151,783 .. 1,080,703,975
bytes on every try - 6 lane attempts x 5 tries, each a requests ChunkedEncodingError "Connection broken:
IncompleteRead" - so the cube sat in owed.failing for good. The same host answers `Range: bytes=1100000000-
1100001023` with 206 and Content-Range bytes 1100000000-1100001023/2167822588. So a break that leaves bytes on disk
now asks for the rest with Range + If-Range and appends. These tests pin, with a fake requests.get (no network) and
with a REAL local HTTP server that cuts the stream (the exception class depends on the transport - R613-R615):
  * break -> 206 resume -> the file is EXACTLY the body; meta is the 200's, never a 206's;
  * a resume answered 200 (the file changed under If-Range) restarts from byte 0 and its headers become the meta;
  * a 206 that does not continue THIS file (Content-Range start / end / total / '*', its Content-Length, its own
    ETag or Last-Modified) is refused: nothing is appended and the next try starts from byte 0;
  * a 416 on a resume is a restart / TransientError, never a DefinitiveError (the lane counts those as refusals);
  * zero-progress breaks spend the tries; progress resumes are capped (RESUME_MAX) and so are connections;
  * a 200 without Accept-Ranges, a usable validator, a Content-Length, or with a Content-Encoding is not resumed.
"""
from __future__ import annotations

import hashlib
import http.server
import os
import sys
import threading
import types

import pytest
import requests
from requests.structures import CaseInsensitiveDict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from updater.errors import DefinitiveError, TransientError  # noqa: E402
from updater.strategies.fetchers import statcan as sc  # noqa: E402

URL = "https://www150.statcan.gc.ca/n1/tbl/csv/12100176-eng.zip"
ETAG = '"813658fc-6621f5a4003f1"'
LM = "Tue, 08 Dec 2026 13:30:57 GMT"
NEW_LM = "Wed, 09 Dec 2026 13:30:57 GMT"
BODY = bytes(range(256)) * 40                     # 10,240 bytes, every offset distinguishable by value
NEW_BODY = bytes(reversed(range(256))) * 40       # the "changed file": same length, other bytes


class _Resp:
    """A streamed requests.Response stand-in. `cut` = how many body bytes arrive before the stream breaks
    (`exc`, by default ChunkedEncodingError as requests raises for urllib3's IncompleteRead); None = whole body."""

    def __init__(self, status, body=b"", headers=None, cut=None, exc=requests.exceptions.ChunkedEncodingError):
        self.status_code = status
        self._body = body
        self._cut = cut
        self._exc = exc
        self.headers = CaseInsensitiveDict(headers or {})

    def iter_content(self, chunk_size=1):
        end = len(self._body) if self._cut is None else self._cut
        for i in range(0, end, 1000):
            yield self._body[i:min(i + 1000, end)]
        if self._cut is not None:
            raise self._exc(f"('Connection broken: IncompleteRead({end} bytes read, "
                            f"{len(self._body) - end} more expected)')")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _full(body=BODY, etag=ETAG, lm=LM, ranges=True, cut=None, extra=None, length=True, **k):
    h = {"server": "cloudflare", "cf-ray": "a672f98c8ecb143f-DFW"}
    if length:
        h["Content-Length"] = str(len(body))
    if ranges:
        h["Accept-Ranges"] = "bytes"
    if etag:
        h["ETag"] = etag
    if lm:
        h["Last-Modified"] = lm
    h.update(extra or {})
    return _Resp(200, body, h, cut=cut, **k)


def _part(start, body=BODY, etag=ETAG, lm=LM, cut=None, cr=None, length=None):
    total = len(body)
    h = {"Content-Range": cr if cr is not None else f"bytes {start}-{total - 1}/{total}",
         "Content-Length": str(total - start if length is None else length),
         "server": "cloudflare", "cf-ray": "b000000000000000-YYZ"}
    if etag:
        h["ETag"] = etag
    if lm:
        h["Last-Modified"] = lm
    if cr == "":
        del h["Content-Range"]
    return _Resp(206, body[start:], h, cut=cut)


@pytest.fixture
def net(monkeypatch):
    """Scripted answers, one per request, plus the request headers each one was sent."""
    script, seen = [], []

    def get(url, headers=None, timeout=None, stream=False, **k):
        seen.append(dict(headers or {}))
        if not script:
            raise AssertionError("more requests than the test scripted")
        return script.pop(0)
    monkeypatch.setattr(requests, "get", get)
    sleeps = []
    monkeypatch.setattr(sc, "time", types.SimpleNamespace(sleep=sleeps.append))
    return types.SimpleNamespace(script=script, seen=seen, sleeps=sleeps)


def _read(p):
    with open(p, "rb") as f:
        return f.read()


def test_a_break_is_resumed_with_range_and_if_range_and_the_bytes_are_exact(net, tmp_path, capsys):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=4321), _part(4321, cut=3000), _part(7321)]
    meta = {}
    assert sc._download(URL, dest, meta=meta) == len(BODY)
    assert _read(dest) == BODY
    assert "Range" not in net.seen[0]
    assert net.seen[1]["Range"] == "bytes=4321-" and net.seen[1]["If-Range"] == ETAG
    assert net.seen[2]["Range"] == "bytes=7321-" and net.seen[2]["If-Range"] == ETAG
    assert all(h.get("Accept-Encoding") == "identity" for h in net.seen), "byte ranges address the encoded body"
    assert meta == {"last_modified": LM, "server": "cloudflare", "cf_ray": "a672f98c8ecb143f-DFW"}, \
        "meta is the 200's, never a 206's"
    assert len(net.sleeps) == 2, "every resume backs off"
    out = capsys.readouterr().out
    assert out.count("resuming at byte") == 2 and "4,321 of 10,240" in out, out


def test_resumes_do_not_spend_the_tries_while_each_one_gains_bytes(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    # 9 breaks, each with progress, against tries=2: the old code gave up after the second break
    net.script += [_full(cut=1000)] + [_part(1000 * k, cut=1000) for k in range(1, 9)] + [_part(9000)]
    assert sc._download(URL, dest, tries=2) == len(BODY)
    assert _read(dest) == BODY


def test_last_modified_is_the_if_range_validator_when_the_etag_is_weak(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(etag='W/"weak"', cut=5000), _part(5000, etag=None)]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert net.seen[1]["If-Range"] == LM


def test_a_resume_answered_200_restarts_from_zero_and_its_headers_become_the_meta(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=6000), _full(body=NEW_BODY, etag='"changed"', lm=NEW_LM)]
    meta = {}
    assert sc._download(URL, dest, meta=meta) == len(NEW_BODY)
    assert _read(dest) == NEW_BODY, "the changed file, whole - not 6,000 old bytes + the new file"
    assert net.seen[1]["If-Range"] == ETAG
    assert meta["last_modified"] == NEW_LM, "meta describes the bytes on disk"


def test_a_changed_file_that_breaks_again_resumes_against_its_own_validator(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=6000), _full(body=NEW_BODY, etag='"changed"', lm=NEW_LM, cut=2000),
                   _part(2000, body=NEW_BODY, etag='"changed"', lm=NEW_LM)]
    assert sc._download(URL, dest) == len(NEW_BODY) and _read(dest) == NEW_BODY
    assert net.seen[2]["Range"] == "bytes=2000-" and net.seen[2]["If-Range"] == '"changed"'


T = len(BODY)
BAD_206 = {
    # each wrong Content-Range carries its own consistent Content-Length, so only the check it names can fire
    "start": dict(cr=f"bytes 4000-{T - 1}/{T}", length=T - 4000),
    "end": dict(cr=f"bytes 5000-{T - 2}/{T}"),
    "total": dict(cr=f"bytes 5000-{T}/{T + 1}", length=T + 1 - 5000),
    "star": dict(cr=f"bytes 5000-{T - 1}/*"),
    "missing": dict(cr=""),
    "garbled": dict(cr="5000-10239/10240"),
    "length": dict(length=T - 5000 + 7),
    "etag": dict(etag='"other"'),
    "last_modified": dict(lm=NEW_LM),
}


@pytest.mark.parametrize("bad", sorted(BAD_206))
def test_a_206_that_does_not_continue_this_file_is_refused_and_the_next_try_starts_over(bad, net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=5000), _part(5000, **BAD_206[bad]), _full()]
    assert sc._download(URL, dest) == len(BODY)
    assert _read(dest) == BODY
    assert "Range" in net.seen[1] and "Range" not in net.seen[2]


def test_an_encoded_206_is_refused(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    enc = _part(5000)
    enc.headers["Content-Encoding"] = "gzip"
    net.script += [_full(cut=5000), enc, _full()]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert "Range" not in net.seen[2]


def test_the_resume_offset_is_checked_against_the_file_on_disk_not_a_counter(net, tmp_path):
    dest = str(tmp_path / "z.zip")

    class _Shrunk(_Resp):
        def __enter__(self):                       # something cut dest back between the two connections
            with open(dest, "r+b") as f:
                f.truncate(4000)
            return self
    shrunk = _part(5000)
    shrunk.__class__ = _Shrunk
    net.script += [_full(cut=5000), shrunk, _full()]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert "Range" not in net.seen[2], "a 206 for byte 5,000 is not appended to a 4,000-byte file"


@pytest.mark.parametrize("bad", ["start", "total", "etag"])
def test_a_refused_206_on_the_last_try_is_transient_and_nothing_was_appended(bad, net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=5000), _part(5000, **BAD_206[bad])]
    with pytest.raises(TransientError, match="refused a resume"):
        sc._download(URL, dest, tries=2)                 # try 1: the cut 200; try 2: the refused 206
    assert os.path.getsize(dest) == 5000


def test_a_416_on_a_resume_restarts_from_zero_and_is_never_definitive(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=5000), _Resp(416, b"", {"server": "cloudflare"}), _full()]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert "Range" not in net.seen[2]
    net.script += [_full(cut=5000), _Resp(416, b"", {"server": "cloudflare"})]
    with pytest.raises(TransientError) as ei:
        sc._download(URL, str(tmp_path / "y.zip"), tries=2)  # try 1: the cut 200; try 2: the 416
    assert not isinstance(ei.value, DefinitiveError)


def test_a_definitive_status_on_the_first_request_is_unchanged(net, tmp_path):
    net.script += [_Resp(404, b"", {"server": "cloudflare"})]
    with pytest.raises(DefinitiveError) as ei:
        sc._download(URL, str(tmp_path / "z.zip"))
    assert ei.value.http_status == 404


def test_zero_progress_breaks_end_in_a_transient_error_after_the_tries(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    # the cut 200 spends try 1; each 206 that gains nothing spends one more
    net.script += [_full(cut=5000)] + [_part(5000, cut=0) for _ in range(4)]
    with pytest.raises(TransientError, match="ChunkedEncodingError"):
        sc._download(URL, dest)
    assert len(net.seen) == 5 and not net.script


def test_progress_resumes_are_capped_even_when_each_gains_a_byte(net, tmp_path, monkeypatch):
    monkeypatch.setattr(sc, "RESUME_MAX", 4)
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=1)] + [_part(k, cut=1) for k in range(1, 30)]
    with pytest.raises(TransientError, match="resume"):
        sc._download(URL, dest)
    assert len(net.seen) == 6, "the first 200, RESUME_MAX free resumes, and the one over the cap"


def test_a_host_that_answers_every_resume_with_a_cut_200_costs_at_most_tries_whole_bodies(net, tmp_path):
    # review of PR #374, finding 2: a 200 to a resume is a RESTART and spends a try. Charged to RESUME_MAX it cost
    # 33 whole bodies at the default (~35 GB for 12100176); the old code cost `tries`. Default RESUME_MAX, no patch.
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=3000) for _ in range(40)]
    with pytest.raises(TransientError, match="ChunkedEncodingError"):
        sc._download(URL, dest)
    assert len(net.seen) == 5, "every connection was a whole-body 200: one try each"
    assert all("Range" in h for h in net.seen[1:]), "each one was asked as a resume"


def test_a_body_longer_than_its_content_length_starts_over_and_is_not_resumed_past_the_end(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    long = _full()
    long.iter_content = lambda chunk_size=1: iter([BODY, b"extra"])
    net.script += [long, _full()]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert "Range" not in net.seen[1], "no `bytes=10245-` request for a 10,240-byte file"


def test_a_short_body_without_an_exception_is_resumed_too(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    short = _full()
    short.iter_content = lambda chunk_size=1: iter([BODY[:3000]])
    net.script += [short, _part(3000)]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert net.seen[1]["Range"] == "bytes=3000-"


@pytest.mark.parametrize("exc", [requests.exceptions.ContentDecodingError, requests.ConnectionError,
                                 requests.Timeout])
def test_every_mid_body_transport_error_is_resumed(exc, net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=5000, exc=exc), _part(5000)]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY


def test_a_file_write_error_is_not_a_transport_cut(net, tmp_path):
    net.script += [_full()]
    with pytest.raises(OSError):
        sc._download(URL, str(tmp_path / "no_such_dir" / "z.zip"))
    assert len(net.seen) == 1


@pytest.mark.parametrize("missing", ["accept_ranges", "validator", "weak_etag_only", "length", "encoded"])
def test_without_what_a_resume_needs_every_try_starts_from_zero_as_before(missing, net, tmp_path):
    dest = str(tmp_path / "z.zip")
    kw = {"accept_ranges": dict(ranges=False), "validator": dict(etag=None, lm=None),
          "weak_etag_only": dict(etag='W/"weak"', lm=None), "length": dict(length=False),
          "encoded": dict(extra={"Content-Encoding": "gzip"})}[missing]
    net.script += [_full(cut=5000, **kw), _full(**kw)]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert all("Range" not in h and "If-Range" not in h for h in net.seen)


def test_without_resume_support_the_tries_are_spent_as_before(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(ranges=False, cut=5000) for _ in range(5)]
    with pytest.raises(TransientError, match="ChunkedEncodingError"):
        sc._download(URL, dest)
    assert len(net.seen) == 5


def test_a_transient_status_on_a_resume_keeps_the_bytes_and_resumes_again(net, tmp_path):
    dest = str(tmp_path / "z.zip")
    net.script += [_full(cut=5000), _Resp(503, b"busy", {"server": "cloudflare"}), _part(5000)]
    assert sc._download(URL, dest) == len(BODY) and _read(dest) == BODY
    assert net.seen[2]["Range"] == "bytes=5000-"


# --------------------------------------------------------------------------- #
# a REAL HTTP server on 127.0.0.1 that cuts every whole-body answer half way (the www150 shape)
# --------------------------------------------------------------------------- #
class _Origin:
    def __init__(self, versions, ignore_if_range=False):
        self.versions = versions                   # [(etag, body)], served in turn: one per connection
        self.ignore_if_range = ignore_if_range
        self.n = 0
        self.log = []


def _handler(origin):
    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, *a):
            pass

        def do_GET(self):
            etag, body = origin.versions[min(origin.n, len(origin.versions) - 1)]
            origin.n += 1
            rng, if_range = self.headers.get("Range"), self.headers.get("If-Range")
            origin.log.append((rng, if_range, self.headers.get("Accept-Encoding")))
            if rng and (origin.ignore_if_range or if_range == etag):
                start = int(rng.split("=")[1].rstrip("-"))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{len(body) - 1}/{len(body)}")
                self.send_header("Content-Length", str(len(body) - start))
                self.send_header("ETag", etag)
                self.end_headers()
                self.wfile.write(body[start:])
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", etag)
            self.send_header("Last-Modified", LM)
            self.end_headers()
            self.wfile.write(body[:len(body) // 2])          # ... and the connection closes: IncompleteRead
    return H


@pytest.fixture
def origin(monkeypatch):
    monkeypatch.setattr(sc, "time", types.SimpleNamespace(sleep=lambda s: None))
    servers = []

    def make(versions, ignore_if_range=False):
        o = _Origin(versions, ignore_if_range)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _handler(o))
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        servers.append(srv)
        return o, f"http://127.0.0.1:{srv.server_address[1]}/12100176-eng.zip"
    yield make
    for s in servers:
        s.shutdown()
        s.server_close()


BIG = os.urandom(3_000_000)
BIG2 = os.urandom(3_000_000)


def test_real_server_cutting_every_whole_body_is_completed_by_one_resume(origin, tmp_path):
    o, url = origin([('"v1"', BIG)])
    dest = str(tmp_path / "z.zip")
    assert sc._download(url, dest) == len(BIG)
    assert hashlib.sha256(_read(dest)).hexdigest() == hashlib.sha256(BIG).hexdigest()
    # urllib3 drops the partial read of the 1 MiB chunk in flight when the stream is cut, so the resume starts at
    # what reached the disk (1,048,576 here), not at the cut (1,500,000) - asked for by the size on disk.
    assert o.log[0][0] is None and len(o.log) == 2
    rng, if_range, enc = o.log[1]
    assert 0 < int(rng[len("bytes="):-1]) <= len(BIG) // 2 and rng.endswith("-")
    assert (if_range, enc) == ('"v1"', "identity")


def test_real_server_that_changes_the_file_and_ignores_if_range_never_splices(origin, tmp_path):
    # connection 1: v1 cut half way; then v2 for ever, a 206 sent whatever If-Range says. The 206's own ETag
    # is v2, so it is refused; the next try starts over and gets v2's 200, cut, then v2's 206: v2 whole.
    o, url = origin([('"v1"', BIG), ('"v2"', BIG2)], ignore_if_range=True)
    dest = str(tmp_path / "z.zip")
    assert sc._download(url, dest) == len(BIG2)
    assert hashlib.sha256(_read(dest)).hexdigest() == hashlib.sha256(BIG2).hexdigest()
