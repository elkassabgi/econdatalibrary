"""Stand-ins for tests/test_origin_service.py - NOT wrangler and NOT the blob store.

    python tests/_fake_service_parts.py service <config>      the real supervisor and router; the instances are
                                                              tests/_fake_origin.py, the sidecar is the one below
    python tests/_fake_service_parts.py sidecar <port>
"""
import http.server
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ME = os.path.abspath(__file__)
SLOTS = {"CATALOG": "aaaa.sqlite", "CATALOG_CLIMATE": "bbbb.sqlite"}


def instance_command(rec: dict) -> list:
    return [sys.executable, "-B", os.path.join(ROOT, "tests", "_fake_origin.py"), str(rec["port"]),
            os.path.join(rec["gen"], "persist"), json.dumps(SLOTS), "--instance", rec["instance"],
            "--child", os.path.join(rec["gen"], "grandchild.pid")]


def service(config: str) -> int:
    sys.path[:0] = [os.path.join(ROOT, "tools", "selfhost", "service"), os.path.join(ROOT, "tools", "selfhost"), ROOT]
    import origin_service
    return origin_service.cmd_run(origin_service.load_config(config), {
        "sidecar": lambda cfg, rec: ([sys.executable, "-B", ME, "sidecar", str(cfg["sidecar_port"])], ROOT),
        "router": lambda cfg, rec: ([sys.executable, "-B", os.path.join(ROOT, "tools", "selfhost", "router.py"), "--state",
                                     os.path.join(cfg["root"], "router_state.json"), "--port", str(cfg["router_port"])], ROOT),
        "instance": lambda cfg, rec: (instance_command(rec), os.path.join(cfg["code"], "api", "worker")),
    })


if __name__ == "__main__":
    if sys.argv[1] == "service":
        raise SystemExit(service(sys.argv[2]))
    http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), http.server.BaseHTTPRequestHandler).serve_forever()
