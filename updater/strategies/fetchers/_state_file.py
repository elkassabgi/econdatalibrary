"""A state file beside the store (publisher dates of the parts, labels, what the store holds): read it, or stop the pass.

WHY. About twenty fetchers read a damaged state file as {}, did their pass, and saved their own few parts over it. The
marks of all other parts were lost: every part was downloaded again (ksh_stadat: 1,642 tables from a site that lets
about 110 through in a pass), and in some sources a guard went quiet without a word - dst took the present dates as done,
cso did not ask for the matrices that CSO does not list, rba did not name a file that left the index.

HOW. No file is a first pass. A file that is there and cannot be read stops the pass, and it stays byte for byte, so a
person can repair it. Call this before the first request, so that the stop costs the publisher nothing.

NOT FOR a bookmark or a cycle file (load_rotation, RotationCycle, _giant): their loss costs one more round, and their own
comments say so. NOT FOR a file with one mark for one download (gleif, maddison, cepii_gravity, noaa): it is right again
after one download."""
from __future__ import annotations

import json
import os

from ... import blob
from ...errors import TransientError

AGAIN = "with {} every part is loaded again"


def load_state(out_dir: str, name: str, source: str, repair: str = AGAIN, shape: type = dict):
    """The object of the file, or an empty `shape` when there is no file. `repair` tells the person what an empty file
    does. An error of the read itself is not caught: it is not "no file" either."""
    raw = blob.read_bytes(os.path.join(out_dir, name))
    if raw is None:
        return shape()
    try:
        d = json.loads(raw.decode("utf-8"))
    except ValueError:                                           # UnicodeDecodeError is one too
        d = None
    if not isinstance(d, shape):
        raise TransientError(f"{source}: {name} cannot be read - nothing is loaded until a person repairs it ({repair})")
    return d
