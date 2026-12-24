"""The one reader of the files in which a person signs that a publisher took values back:
bea_withdrawals.yaml (updater/strategies/fetchers/bea.py) and value_withdrawals.yaml (updater/merge_guard.py)."""
from __future__ import annotations

import datetime as dt
import re

MAX_DAYS = 7
KEYS = ("group", "cells", "cells_sha256", "reason_quote", "reason_url", "by", "acked_utc", "expires_utc")


def _store_file(group: str) -> bool:
    return re.fullmatch(r"[a-z0-9_]+/[^\s*?\\]+\.parquet", group) is not None


def load(today, path, group_ok=_store_file, group_is="'<source>/<file>.parquet'") -> tuple:
    """({group: entry} valid today, None), or ({}, why). ONE invalid entry voids the whole file (the rule of
    updater/stuck_acks.yaml), and every group then keeps the plain limit."""
    import yaml                                                      # noqa: PLC0415
    try:
        with open(path, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh)
    except Exception as e:                                           # noqa: BLE001 - fail closed: no entry counts
        return {}, f"could not be read ({type(e).__name__})"
    if not isinstance(doc, dict) or set(doc) != {"withdrawals"}:
        return {}, "the top level must be a mapping whose only key is `withdrawals`"
    if doc["withdrawals"] is not None and not isinstance(doc["withdrawals"], list):
        return {}, "`withdrawals` must be a list"
    out: dict = {}
    for i, a in enumerate(doc["withdrawals"] or [], 1):
        if not isinstance(a, dict) or set(a) != set(KEYS):
            return {}, f"entry {i} must have exactly the keys {', '.join(KEYS)}"
        group, quote = str(a["group"]), str(a["reason_quote"] or "").strip()
        if not group_ok(group):
            return {}, f"entry {i}: group is not {group_is}"
        if type(a["cells"]) is not int or a["cells"] < 1:
            return {}, f"entry {i}: cells is not a whole number above 0"
        if not re.fullmatch(r"[0-9a-f]{64}", str(a["cells_sha256"])):
            return {}, f"entry {i}: cells_sha256 is not a sha256 in small letters"
        if len(quote) < 20 or (quote.startswith("<") and quote.endswith(">")):
            return {}, f"entry {i}: reason_quote is not a verbatim quote of at least 20 characters"
        if not re.fullmatch(r"https?://\S+", str(a["reason_url"] or "").strip()) or not str(a["by"] or "").strip():
            return {}, f"entry {i}: reason_url is not an http(s) URL, or `by` is empty"
        try:
            acked, expires = (dt.date.fromisoformat(str(a[k])[:10]) for k in ("acked_utc", "expires_utc"))
        except ValueError:
            return {}, f"entry {i}: acked_utc / expires_utc is not a date"
        if acked > today or expires < acked or (expires - acked).days > MAX_DAYS:
            return {}, (f"entry {i}: acked_utc is in the future, or expires_utc is not within {MAX_DAYS} days "
                        f"after it")
        if group in out:
            return {}, f"entry {i}: a second entry for {group}"
        out[group] = {"cells": a["cells"], "sha256": str(a["cells_sha256"]), "by": str(a["by"]).strip(), "acked": acked,
                      "expires": expires}
    return {g: e for g, e in out.items() if e["expires"] >= today}, None
