import json
import os
import sys
import time
from collections import Counter
from threading import Lock


class Metrics:
    def __init__(self):
        self.lock = Lock()
        self.counts = Counter()

    def event(self, event, **fields):
        with self.lock:
            self.counts[event] += 1
            if fields.get("error"):
                self.counts["errors"] += 1
            active = self.counts["accepted"] - self.counts["closed"]
            payload = {
                "time": time.time(),
                "event": event,
                "active_connections": active,
                **self.counts,
                **fields,
            }
            print(json.dumps(payload, separators=(",", ":"), default=str), flush=True)


def resource_snapshot():
    """Return process metrics with platform-specific FD/handle labels."""
    snapshot = {
        "platform": sys.platform,
        "process_cpu_seconds_total": round(sum(os.times()[:2]), 6),
        "memory_rss_bytes": None,
        "resource_metric": None,
        "resource_metric_value": None,
    }
    if sys.platform.startswith("linux") and os.path.exists("/proc/self/statm"):
        with open("/proc/self/statm", encoding="ascii") as src:
            pages = int(src.read().split()[1])
        snapshot["memory_rss_bytes"] = pages * os.sysconf("SC_PAGE_SIZE")
        snapshot["resource_metric"] = "open_file_descriptors"
        snapshot["resource_metric_value"] = len(os.listdir("/proc/self/fd"))
    elif os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess()
        memory_info = ctypes.windll.psapi.GetProcessMemoryInfo
        memory_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        memory_info.restype = wintypes.BOOL
        if memory_info(process, ctypes.byref(counters), counters.cb):
            snapshot["memory_rss_bytes"] = counters.WorkingSetSize
        handles = wintypes.DWORD()
        handle_count = ctypes.windll.kernel32.GetProcessHandleCount
        handle_count.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        handle_count.restype = wintypes.BOOL
        if handle_count(process, ctypes.byref(handles)):
            snapshot["resource_metric"] = "process_handles"
            snapshot["resource_metric_value"] = handles.value
    elif os.path.isdir("/proc/self/fd"):
        snapshot["resource_metric"] = "open_file_descriptors"
        snapshot["resource_metric_value"] = len(os.listdir("/proc/self/fd"))
    return snapshot
