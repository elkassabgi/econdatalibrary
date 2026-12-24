"""o7, the small publish: put ONE local parquet in place of R2's object, for a file that a person signed keep-local.

Only the keys of ALLOWED. Today that is one: unctad_ciocgeaia. Its R2 parquet has the first of January as the date of
each year; the public CSVs and the local file have the 31st of December (112 rows on both sides, compared 2026-12-24).

    (default)  the dry run: both sides are compared with the two pinned hashes, and R2's object is downloaded to
               --out as the backup, with its md5 proven against the ETag. R2 is only read.
    --apply    the same, then one conditional PUT (updater.blob put_if): R2 itself refuses it when the object is not
               the pinned version any more. Then the object is read back and its sha256 is compared.
    THE WAY BACK is the same command with --file <the backup>, the backup's sha256 and the new ETag.
    AGAIN      after a cut: when R2 holds the bytes of the local file already, nothing is sent and rc is 0.

It refuses after the CUTOVER flag, a changed file, a changed object, and a multipart ETag that no part size gives.
rc 0 good; 1 R2 refused the PUT or the proof failed; 2 refused, nothing was sent.

    python tools/selfhost/publish_one.py --key clean_full/unctad_ciocgeaia/unctad_ciocgeaia.parquet \\
        --data E:/research/econfindatalibrary/data --local-sha256 <64 hex> --r2-etag <etag> --out F:/... [--apply]
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import levelkit as K  # noqa: E402

ALLOWED = ("clean_full/unctad_ciocgeaia/unctad_ciocgeaia.parquet",)
MAX_BYTES = 64 * K.MIB


def fetch(s3, key: str) -> tuple:
    r = s3.get_object(Bucket=K.BUCKET, Key=key)
    if r["ContentLength"] > MAX_BYTES:
        raise K.Refused("the object is too large for this tool")
    return r["Body"].read(), K.norm_etag(r["ETag"])


def run(a, client=None, store=None) -> int:
    from core import cutover                                             # noqa: PLC0415
    cutover.refuse_if_cut_over("publish_one - it writes to R2, which is the old copy after T0")
    if a.key not in ALLOWED:
        raise K.Refused("this key is not in ALLOWED")
    out = K.out_dir(a.out)
    src = a.file or os.path.join(os.path.abspath(a.data), *a.key.split("/"))
    with open(src, "rb") as f:
        body = f.read(MAX_BYTES + 1)
    want = hashlib.sha256(body).hexdigest()
    if want != a.local_sha256.lower() or not (body[:4] == body[-4:] == b"PAR1"):
        raise K.Refused("the local file is not the signed parquet (sha256)")
    s3 = client or K.open_client(("GetObject",))
    old, etag = fetch(s3, a.key)
    if hashlib.sha256(old).hexdigest() == want:
        print(f"R2 holds these bytes already (ETag {etag}); nothing was sent")
        return 0
    if etag != K.norm_etag(a.r2_etag):
        raise K.Refused("R2's object is not the signed version (ETag)")
    backup = os.path.join(out, f"r2_before_{etag}.parquet")
    if not os.path.exists(backup):
        with open(backup + ".tmp", "wb") as f:
            f.write(old)
            f.flush()
            os.fsync(f.fileno())
        os.replace(backup + ".tmp", backup)
    if K.sha256_file(backup) != hashlib.sha256(old).hexdigest() or K.file_matches_etag(backup, etag) is not True:
        raise K.Refused("the backup is not proven equal to R2's object")
    rec = {"utc": K.utcnow(), "key": a.key, "file": src, "local_sha256": want, "local_size": len(body),
           "r2_etag_before": etag, "r2_size_before": len(old), "backup": backup, "backup_sha256": K.sha256_file(backup)}
    K.append_line(os.path.join(out, "publish_one.jsonl"), {**rec, "event": "intent" if a.apply else "dry run"})
    print(f"R2 {len(old)} bytes, ETag {etag}; local {len(body)} bytes; backup {backup}, sha256 {rec['backup_sha256']}")
    if not a.apply:
        print("dry run: nothing was sent")
        return 0
    if store is None:
        from updater.blob import R2Blob                                  # noqa: PLC0415
        store = R2Blob(K.BUCKET)
    new = store.put_if(a.key, body, if_match=etag)
    if new is None:
        K.append_line(os.path.join(out, "publish_one.jsonl"), {"utc": K.utcnow(), "event": "refused by R2"})
        print("R2 REFUSED the PUT: the object changed after our reading. Nothing was written")
        return 1
    now, etag2 = fetch(s3, a.key)
    good = hashlib.sha256(now).hexdigest() == want
    K.append_line(os.path.join(out, "publish_one.jsonl"), {"utc": K.utcnow(), "event": "sent", "r2_etag": etag2,
                                                            "proven": good})
    print(f"{'PROVEN' if good else 'NOT PROVEN'}: R2 now has ETag {etag2}. The way back: --file {backup} "
          f"--local-sha256 {rec['backup_sha256']} --r2-etag {etag2}")
    return 0 if good else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="o7: publish one signed local parquet to R2")
    ap.add_argument("--key", required=True)
    ap.add_argument("--data", default=os.path.join(K.ROOT, "data"))
    ap.add_argument("--file", help="another file than the one of the store: the backup, for the way back")
    ap.add_argument("--local-sha256", required=True)
    ap.add_argument("--r2-etag", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    try:
        return run(a)
    except (K.Refused, OSError) as e:
        print(f"REFUSED: {e if isinstance(e, K.Refused) else type(e).__name__}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
