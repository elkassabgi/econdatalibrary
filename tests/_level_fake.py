"""A small in-memory R2 for the S5 level tools' tests. It has a real botocore event system, so the read-only hook
is really installed and really runs, and it can change an object between two requests."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import os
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


class World:
    """A scan folder, run folders and a small econ checkout, written as scan and footer_runs.py write them."""

    def __init__(self, tmp, stores):
        import evidence as E
        import levelkit as K
        self.E, self.K, self.t, self.stores, self.files, self.md5s = E, K, tmp, stores, {}, {}
        self.data, self.scan, self.repo = (str(tmp / n) for n in ("data", "scan", "econ"))
        self.src, self.withheld = str(tmp / "sources.json"), False
        for p in E.FIXED:
            f = os.path.join(self.repo, *p.split("/"))
            os.makedirs(os.path.dirname(f), exist_ok=True)
            with open(f, "w") as h:
                h.write(p)
        self.save()

    def save(self):
        self.K.write_json(self.src, {"stores": self.stores, "names_withheld": self.withheld})

    def put(self, st, name, root="clean_full", local=b"local", r2=9, etag="e1", r2_dt=0.0,
            ns=int(T0.timestamp()) * 10**9):
        """One file; local=None or r2=None leaves that side out. The sizes differ, so md5 has nothing to say."""
        s = self.files.setdefault((root, st), {"local": {}, "r2": {}})
        p = os.path.join(self.data, root, st, *(name + ".parquet").split("/"))
        for side in s.values():
            side.pop(name, None)
        if local is not None:
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "wb") as f:
                f.write(local)
            os.utime(p, ns=(ns, ns))
            x = os.stat(p)
            s["local"][name] = [x.st_size, x.st_mtime_ns]
        if r2 is not None:
            s["r2"][name] = [r2, etag, T0.timestamp() + r2_dt]

    def listed(self, utc="2026-12-10T02:00:00Z", start="2026-12-10T02:00:00Z", to=None, form=2, bad=(), errors=()):
        """What `scan --relist --md5` leaves behind."""
        d = to or self.scan
        for n in ("list", "md5"):
            os.makedirs(os.path.join(d, n), exist_ok=True)
        self.K.write_json(os.path.join(d, "round.json"), {"start_utc": start})
        self.K.write_json(os.path.join(d, "summary.json"), {"stores_not_listed": list(bad),
                                                              "store_errors": [[e, "503"] for e in errors]})
        for (root, st), s in self.files.items():
            self.K.write_json(os.path.join(d, "list", f"{root}__{st}.json"),
                              {"v": form, "root": root, "store": st, "utc": utc, "error": None, **s})
            self.K.write_json(os.path.join(d, "md5", f"{root}__{st}.json"), self.md5s.get((root, st), {}))

    def md5(self, st, name, says, root="clean_full", read=()):
        """`read`: (time,) when the reading began, as scan writes it now; () is a record of the older form."""
        s = self.files[root, st]
        self.md5s.setdefault((root, st), {})[name] = [*s["local"][name], s["r2"][name][1], says, *read]

    def run(self, folder, st, content=False, root="clean_full", asked=None, start="2026-12-10T01:00:00Z", drop=None,
            state="done", versions=None, **lists):
        """What footer_runs.py leaves behind for the files that `put` made."""
        d = str(self.t / folder)
        os.makedirs(d, exist_ok=True)
        base = os.path.join(d, f"{root}__{st}" if asked else st)
        s = self.files.get((root, st), {"local": {}, "r2": {}})
        now = {n: self.E.version(s, n) for n in s["local"] if n in s["r2"]}
        res = {"source": st, "root": root, "same": 0, "behind": [], "ahead": [], "r2_only": [], "local_only": [],
               "errors": [], **({"revised": []} if content or asked else {}), **lists}
        res.pop(drop, None)
        self.K.write_json(base + ".json", res)
        self.K.write_json(base + ".versions.json", {"root": root, "versions": now if versions is None else versions,
                                                    "moved": []})
        self.K.write_json(base + ".receipt.json", {
            "store": st, "content": content, "asked": asked, "state": state, "start_utc": start,
            "json_sha256": self.K.sha256_file(base + ".json"),
            "versions_sha256": self.K.sha256_file(base + ".versions.json"),
            "code": self.E.code_now(self.repo, self.stores)})
        return base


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
