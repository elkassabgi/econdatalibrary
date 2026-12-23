"""A stand-in for one origin instance in the swap tests (tests/test_selfhost_swap.py) - NOT wrangler.

It serves from the two slot files the swap placed in its persist dir, the way the worker's bindings would:
CATALOG for everything, CATALOG_CLIMATE for noaa ids (the worker's CATALOG_SHARD_FOR). It requires the
origin secret, marks every answer x-econ-origin: 1 and x-econ-instance: <its instance id>, answers metadata
like the real worker (the REQUESTED id echoed, the title read from the database), and has a slow path to
hold a request in flight. It also answers /v1/withheld and one CSV row per series, and reads the file `mode` beside
its persist dir on EVERY request (absent = ok), for tests/test_origin_service.py:
    empty: CSV rows without values   open: no secret asked   die: the process ends   hang: no answer
    fewer: one source only           noclimate: a broken climate file                nolist: /v1/withheld fails
    withheld: the first primary sample is on the withheld list          leak: it is on the list and answers all the same
    newempty: CSV rows without values for an id with ":new"              stale: /v1/last-updates gives an old time

    python tests/_fake_origin.py <port> <persist> <slots json> --instance <id> [--child <pidfile>]
        [--unmarked] [--die] [--garbage] [--gate <source or series id>,...] [--other-instance-on-metadata]
"""
import contextlib
import http.server
import json
import os
import sqlite3
import subprocess
import sys
import time

SLOT_DIR = os.path.join("v3", "d1", "miniflare-D1DatabaseObject")


def main():
    port, persist, slots = int(sys.argv[1]), sys.argv[2], json.loads(sys.argv[3])
    flags = sys.argv[4:]
    if "--die" in flags:
        sys.exit(3)
    if "--child" in flags:                               # a workerd-like child the stop must also end
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
        with open(flags[flags.index("--child") + 1], "w") as fh:
            fh.write(str(child.pid))
    secret = open(os.path.join(os.getcwd(), ".dev.vars")).read().split("ORIGIN_SECRET=", 1)[1].split()[0].strip("\"'")
    instance = flags[flags.index("--instance") + 1] if "--instance" in flags else ""
    gated = set(flags[flags.index("--gate") + 1].split(",")) if "--gate" in flags else set()
    files = {b: os.path.join(persist, SLOT_DIR, f) for b, f in slots.items()}

    def db(binding):
        return sqlite3.connect(f"file:{files[binding]}?mode=ro", uri=True)

    def first_id():
        c = db("CATALOG")
        src = c.execute("SELECT source_id FROM source ORDER BY source_id").fetchone()[0]
        sid = c.execute("SELECT series_id FROM series WHERE source_id=? LIMIT 1", (src,)).fetchone()[0]
        c.close()
        return sid

    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, status, obj):
            body = b"{not json" if "--garbage" in flags and status == 200 else json.dumps(obj).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            if "--unmarked" not in flags:
                self.send_header("x-econ-origin", "1")
            if instance:
                other = "--other-instance-on-metadata" in flags and self.path.endswith(".metadata.json")
                self.send_header("x-econ-instance", "someone-else" if other else instance)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            mode = ""
            with contextlib.suppress(OSError), open(os.path.join(os.path.dirname(persist), "mode")) as fh:
                mode = fh.read().strip()
            if mode == "die":
                os._exit(7)
            if mode == "hang":
                time.sleep(600)
            if mode != "open" and self.headers.get("x-econ-origin-secret") != secret:
                return self._send(403, {"error": "secret"})
            if self.path == "/v1/sources":
                c = db("CATALOG")
                rows = [r[0] for r in c.execute("SELECT source_id FROM source") if r[0] not in gated]
                c.close()
                return self._send(200, {"sources": [{"source": r} for r in rows[:1 if mode == "fewer" else None]],
                                        "port": port})
            if self.path == "/v1/withheld":
                return self._send(500, {}) if mode == "nolist" else self._send(
                    200, {"version": 1, "ids": {first_id(): {}} if mode in ("withheld", "leak") else {}})
            if self.path == "/v1/last-updates":
                c = db("CATALOG")
                rows = c.execute("SELECT source_id, MAX(last_success_utc) FROM unit_state GROUP BY source_id").fetchall()
                c.close()
                return self._send(200, {"datasets": [{"source": s, "last_updated": "2020-01-01T00:00:00Z" if mode == "stale"
                                                      else t} for s, t in rows]})
            if self.path.startswith("/v1/series/") and self.path.endswith(".csv"):
                sid = self.path[len("/v1/series/"):-len(".csv")]
                value = "" if mode == "empty" or mode == "newempty" and ":new" in sid else 1.5
                body = f"# note\nseries_id,obs_date,value\n{sid},2020-01-01,{value}\n".encode()
                self.send_response(200)
                for k, v in (("content-type", "text/csv"), ("content-length", str(len(body))), ("x-econ-origin", "1"),
                             ("x-econ-instance", instance)):
                    self.send_header(k, v)
                self.end_headers()
                return self.wfile.write(body)
            if self.path.startswith("/v1/series/slow?"):      # under the edge's prefix: the router forwards no other
                time.sleep(float(self.path.split("=")[1]))
                return self._send(200, {"slow": True, "port": port})
            if self.path.startswith("/v1/series/") and self.path.endswith(".metadata.json"):
                sid = self.path[len("/v1/series/"):-len(".metadata.json")]
                if mode == "withheld" and sid == first_id() or mode == "noclimate" and sid.startswith("noaa:"):
                    return self._send(404, {"error": "withheld"})
                if sid.split(":")[0] in gated or sid in gated:
                    return self._send(451, {"error": "not_redistributable"})
                c = db("CATALOG_CLIMATE" if sid.startswith("noaa:") else "CATALOG")
                row = c.execute("SELECT title FROM series WHERE series_id=?", (sid,)).fetchone()
                c.close()
                # like metadata.ts: the id is the one ASKED for; the title is the database's
                return self._send(200, {"series_id": sid, "title": row[0], "port": port}) if row else self._send(404, {})
            return self._send(404, {"port": port})

    http.server.ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()


if __name__ == "__main__":
    main()
