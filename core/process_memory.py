"""The highest memory of THIS process since it began, on Linux and on Windows.

Until 2026-12-24 only the cloud runs printed it (the module `resource` is POSIX only), so the sources that run on the
desktop had no number at all when their limits were set. A program that this process started is not in it.
"""
from __future__ import annotations

import sys


def peak_mb() -> dict:
    """{"rss": MB} on Linux; {"rss": MB, "commit": MB} on Windows; {} when the system does not tell.
    rss = the highest resident set (the working set on Windows). commit = the highest private memory that the process
    had asked for: that is what runs out first on Windows, and the working set can be smaller."""
    try:
        if sys.platform != "win32":
            import resource
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss          # KB; bytes on macOS
            return {"rss": peak / (1024.0 ** 2 if sys.platform == "darwin" else 1024.0)}
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):                    # PROCESS_MEMORY_COUNTERS
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [(n, ctypes.c_size_t) for n in (
                "PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage", "QuotaPagedPoolUsage",
                "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage", "PagefileUsage", "PeakPagefileUsage")]
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.GetCurrentProcess.restype = wintypes.HANDLE
        k.K32GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        c = Counters(cb=ctypes.sizeof(Counters))
        if not k.K32GetProcessMemoryInfo(k.GetCurrentProcess(), ctypes.byref(c), c.cb):
            return {}
        return {"rss": c.PeakWorkingSetSize / 1024.0 ** 2, "commit": c.PeakPagefileUsage / 1024.0 ** 2}
    except Exception:                                        # noqa: BLE001 - a missing number never ends a pass
        return {}


def words() -> str:
    """", peak_rss=1,234MB, peak_commit=1,300MB" for the line of a unit; "" when the system does not tell."""
    return "".join(f", peak_{k}={v:,.0f}MB" for k, v in peak_mb().items())
