"""For tests/test_nightly_swap.py: the places of one Rig (tests/test_origin_service.py) for tools/selfhost/nightly_swap.py,
in this process or in a child that ends itself in the middle of a swap, as a power cut does.

    python tests/_fake_nightly.py <json of the places> <kill point>
"""
import json
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "tests"), os.path.join(ROOT, "tools", "selfhost", "service"),
                os.path.join(ROOT, "tools", "selfhost"), ROOT]
import _fake_service_parts as parts  # noqa: E402
import nightly_swap  # noqa: E402
import swap  # noqa: E402
from core import catalog_path, cutover  # noqa: E402

DAY = "2031-01-15"                                       # a night far from today; 02:10 of the next morning in Chicago:
NOW = "2031-01-16T08:10:00Z"
KILLS = ("copy", "asked", "recorded", "flipped", "after")


def freeze(worker_dir, dest):
    """A frozen worker without git. The file <work>/next_mode sets the mode of the new stand-in instance."""
    shutil.copytree(worker_dir, os.path.join(dest, "api", "worker"))
    gen = os.path.dirname(dest)
    planned = os.path.join(os.path.dirname(gen), "next_mode")
    if os.path.exists(planned):
        shutil.copy(planned, os.path.join(gen, "mode"))
    return os.path.join(dest, "api", "worker"), "test-sha"


def places(r) -> dict:
    return {"tmp": r.tmp, "work": r.work, "root": r.root, "cat": r.cat, "worker": r.worker, "router": r.ports["router"]}


def config(p: dict, **over) -> nightly_swap.Cfg:
    return nightly_swap.Cfg(**{**dict(
        logs=os.path.join(p["tmp"], "logs"), work=p["work"], state=os.path.join(p["root"], "router_state.json"),
        router=f"http://127.0.0.1:{p['router']}", worker_dir=p["worker"],
        backup_log=os.path.join(p["tmp"], "backup_log.jsonl"), public="", origin_wait_s=30.0, port_wait_s=60.0,
        again_s=0.01, swap_args=dict(freeze=freeze, slots=parts.SLOTS, health_timeout=30, drain_timeout=20,
                                           space_check=False)), **over})


def after_t0(p: dict, setattr_) -> None:
    live = os.path.join(p["tmp"], "live")
    os.makedirs(live, exist_ok=True)
    setattr_(catalog_path, "LIVE_STORE_ROOT", ROOT)          # this checkout stands in for the live one: it gets the lock
    setattr_(catalog_path, "BUILD_PATH", p["cat"])
    setattr_(catalog_path, "LIVE_STATE_DIR", live)
    setattr_(catalog_path, "LOCK_PATH", os.path.join(live, "writer.lock"))
    setattr_(cutover, "FLAG_PATH", os.path.join(live, "CUTOVER"))
    open(cutover.FLAG_PATH, "w").close()
    setattr_(swap, "state_db_path", lambda: None)


def die(*_a, **_k):
    os._exit(9)


def kill_at(point: str) -> None:
    if point == "copy":                                  # the copies are there, nothing is asked
        swap.samples = die
    elif point == "asked":                               # the service has the request; nothing is recorded
        real = swap.ask_service

        def ask(*a, **k):
            real(*a, **k)
            die()
        swap.ask_service = ask
    elif point == "recorded":                            # "starting" is on record, the router was not flipped
        swap.health = die
    elif point == "flipped":                             # the router serves the new one, the record says "starting"
        swap._after_flip = die
    elif point == "after":                               # the swap is complete, its checks are not made
        nightly_swap.after_flip = die


if __name__ == "__main__":
    where = json.loads(sys.argv[1])
    after_t0(where, setattr)
    kill_at(sys.argv[2])
    nightly_swap.tick(config(where), nightly_swap.parse(NOW))
