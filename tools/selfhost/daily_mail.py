"""After T0: send the daily report from the workstation (T0 plan B39, C10). Started by run_daily_gate.ps1 only.

  python tools/selfhost/daily_mail.py --parts logs/daily_gate.parts.json --result logs/daily_gate.result.json
  ... --plain hung|crashed     the SHORT mail, when the full report gave no answer

It loads the checkout's .env (core.config.load_env) BEFORE updater.send_digest is imported, because that module reads
its recipient at import. The report is the one updater.send_digest builds. --result is written directly after the send:
{day, utc, path, sent}; "sent" is true only when a mail service confirmed the mail. Exit 0 = sent, 3 = not sent,
4 = refused (before T0). No address and no key is printed.

The short mail imports nothing of the updater: what broke the report must not break it too (R1898).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
SENT = ("cloudflare", "resend")


def write_result(path: str, day: str, how: str) -> bool:
    rec = {"day": day, "utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "path": how,
           "sent": how in SENT}
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="ascii") as fh:
        json.dump(rec, fh)
    os.replace(tmp, path)
    return rec["sent"]


def short_mail(doc: dict, why: str) -> tuple:
    """(subject, text) of the short mail: which part hung, and what was not reported."""
    lines = [f"The full daily report {why}, so this short mail goes instead.",
             "It does not say which sources need attention. Read the logs on the workstation.", ""]
    parts = doc.get("parts") or []
    for p in parts:
        lines.append(f"  {p.get('name')}: {p.get('state')} (exit {p.get('rc')}, {p.get('minutes')} min of "
                     f"{p.get('limit_min')}, logs/{p.get('log')})")
    if not parts:
        lines.append("  no result of any check was handed over")
    if not any(p.get("name") == "value check" and p.get("state") in ("ok", "red") for p in parts):
        lines.append("  values NOT CHECKED: the value check gave no answer")
    lines += [f"  report mail: {why}", "", f"Day {doc.get('day')} (Chicago), started {doc.get('started')}."]
    hung = [str(p.get("name")) for p in parts if p.get("state") == "hung"]
    if why == "hung":
        hung.append("report mail")
    what = ("hung: " + ", ".join(hung)) if hung else "the report crashed"
    return f"econdatalibrary daily: ATTENTION - no full report ({what})", chr(10).join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--parts", required=True)
    ap.add_argument("--result", required=True)
    ap.add_argument("--plain", choices=("hung", "crashed"))
    a = ap.parse_args(argv)
    from core import cutover
    if not cutover.is_cut_over():
        print("refused: before T0 the GitHub workflow mails the report")
        return 4
    with open(a.parts, encoding="utf-8-sig") as fh:
        doc = json.load(fh)
    day = str(doc["day"])
    from core import config
    config.load_env()
    if a.plain:
        from core.status_mail import send_status_mail
        subject, text = short_mail(doc, a.plain)
        how = send_status_mail(subject, text, None, sender="Econ Data Library <noreply@hfdatalibrary.com>",
                               to=os.environ.get("DIGEST_TO") or "admin@hfdatalibrary.com",
                               user_agent="econdatalibrary-digest/1.0", log=lambda m: print(f"[daily-mail] {m}", flush=True))
    else:
        from updater import send_digest
        built = dt.datetime.now(dt.timezone.utc)
        how = send_digest.main(selfhost=doc)
    sent = write_result(a.result, day, how or "failed")      # first: without it the runner sends the mail again
    if sent and not a.plain:    # the next report begins here; the short mail has no line of a pass, so it does not count
        try:
            from updater import pass_runs
            pass_runs.report_was_built(built, os.path.dirname(os.path.abspath(a.result)))
        except Exception as e:                                        # noqa: BLE001 - the mail is out
            print(f"[daily-mail] WARNING: the time of this report was not kept ({type(e).__name__}); the next report "
                  f"tells its runs of the updater again", flush=True)
    return 0 if sent else 3


if __name__ == "__main__":
    raise SystemExit(main())
