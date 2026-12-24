"""The one rule for a loader's working files, for core/ and tools/. The rule itself is in the published client
(clients/python/econdl/_storefiles.py), because that client is a reader too and cannot import core."""
from __future__ import annotations

import os
import sys

_CLIENT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "clients", "python")
if _CLIENT not in sys.path:
    sys.path.insert(0, _CLIENT)

from econdl._storefiles import WORKING_DIRS, data_files, is_working_file  # noqa: E402,F401
