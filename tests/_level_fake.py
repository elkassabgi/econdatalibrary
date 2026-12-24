"""A small in-memory R2 for the S5 level tools' tests. It has a real botocore event system, so the read-only hook
is really installed and really runs, and it can change an object between two requests."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
from types import SimpleNamespace

from botocore.hooks import HierarchicalEmitter

T0 = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)
MIB = 1 << 20


class ClientErr(Exception):
    def __init__(self, status):
        super().__init__("https://secret-endpoint.example")
        self.response = {"Error": {"Code": str(status)}, "ResponseMetadata": {"HTTPStatusCode": status}}


def multipart(body: bytes, ps: int) -> str:
    parts = [body[i:i + ps] for i in range(0, len(body), ps)]
    return hashlib.md5(b"".join(hashlib.md5(p).digest() for p in parts)).hexdigest() + f"-{len(parts)}"


class FakeS3:
    def __init__(self, objects=None, page=2):
        self.meta = SimpleNamespace(events=HierarchicalEmitter())
        self.o, self.page, self.log, self.before = {}, page, [], None
        for k, v in (objects or {}).items():
            self.put(k, v)

    def put(self, key, body, lm=T0, etag=None):
        self.o[key] = {"body": body, "lm": lm, "etag": etag or hashlib.md5(body).hexdigest()}

    def _emit(self, op, key):
        self.meta.events.emit(f"before-call.s3.{op}", model=SimpleNamespace(name=op))
        self.log.append((op, key))
        if self.before:
            self.before(op, key)

    def list_objects_v2(self, Bucket, Prefix, Delimiter=None, ContinuationToken=None, **_k):
        self._emit("ListObjectsV2", Prefix)
        keys, subs = [], set()
        for k in sorted(self.o):
            if k.startswith(Prefix):
                rest = k[len(Prefix):]
                if Delimiter and Delimiter in rest:
                    subs.add(Prefix + rest.split(Delimiter)[0] + Delimiter)
                else:
                    keys.append(k)
        i = int(ContinuationToken or 0)
        r = {"Contents": [{"Key": k, "Size": len(self.o[k]["body"]), "ETag": f'"{self.o[k]["etag"]}"',
                           "LastModified": self.o[k]["lm"]} for k in keys[i:i + self.page]],
             "IsTruncated": i + self.page < len(keys)}
        if i == 0:
            r["CommonPrefixes"] = [{"Prefix": p} for p in sorted(subs)]
        if r["IsTruncated"]:
            r["NextContinuationToken"] = str(i + self.page)
        return r

    def _one(self, key):
        if key not in self.o:
            raise ClientErr(404)
        x = self.o[key]
        return {"ETag": f'"{x["etag"]}"', "LastModified": x["lm"], "ContentLength": len(x["body"])}

    def head_object(self, Bucket, Key):
        self._emit("HeadObject", Key)
        return self._one(Key)

    def get_object(self, Bucket, Key, **_k):
        self._emit("GetObject", Key)
        r = {**self._one(Key), "Body": io.BytesIO(self.o[Key]["body"])}
        self.meta.events.emit("after-call.s3.GetObject", parsed=r, model=SimpleNamespace(name="GetObject"))
        return r

    def put_object(self, **_k):
        self._emit("PutObject", "")
