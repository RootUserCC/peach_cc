"""Bounded ordered reads. Filesystem workers never receive a writable ledger."""

import os
import threading
import time
from contextlib import contextmanager
from contextvars import copy_context
from concurrent.futures import ThreadPoolExecutor, wait
from functools import lru_cache
from pathlib import PureWindowsPath
from . import processing_control as pc
from .parallel8 import Lane, width


def high():
    control = pc.CURRENT.get()
    return bool(control and width(control.mode) > 1)


@lru_cache(64)
def remote_drive(root):
    if not root or root.startswith("\\\\"):
        return True
    if os.name != "nt":
        return False
    import ctypes

    fs = ctypes.create_unicode_buffer(256)
    api = ctypes.windll.kernel32
    return (
        api.GetDriveTypeW(root) != 3
        or not api.GetVolumeInformationW(root, None, 0, None, None, None, fs, 256)
        or fs.value.upper() not in ("NTFS", "REFS")
    )


def remote(path):
    name = str(path).casefold()
    prefixes = os.environ.get("PEACH_CLOUD_ROOTS", "").split(";")
    return (
        any(prefix and name.startswith(prefix.casefold()) for prefix in prefixes)
        or any(tag in name for tag in ("cloudfs", "clouddrive", "webdav", "rclone", "\\115\\", "/115/"))
        or remote_drive(PureWindowsPath(name).anchor)
    )


_guard = threading.Condition()
_running = {}
_pressure = {}


def throttle(path):
    with _guard:
        _pressure["cloud" if remote(path) else "local"] = (1, time.monotonic() + 60)


@contextmanager
def slot(path, slow=5):
    if not path:
        yield
        return
    cloud = remote(path)
    key = "cloud" if cloud else "local"
    ceiling = 3 if cloud else 8
    with _guard:
        while True:
            cap, until = _pressure.get(key, (ceiling, 0))
            if time.monotonic() > until and cap < ceiling:
                cap += 1
                _pressure[key] = (cap, time.monotonic() + 20)
            if _running.get(key, 0) < cap:
                _running[key] = _running.get(key, 0) + 1
                break
            _guard.wait(0.2)
    start = time.monotonic()
    failed = False
    try:
        yield
    except TimeoutError, OSError:
        failed = True
        raise
    finally:
        with _guard:
            _running[key] -= 1
            if failed or time.monotonic() - start > slow:
                _pressure[key] = (1 if failed else max(1, cap // 2), time.monotonic() + 60)
            _guard.notify_all()


class Reads:
    def __init__(self, count):
        self.count = count
        self.pool = ThreadPoolExecutor(count, thread_name_prefix="Scan8")
        self.parent = pc.CURRENT.get()
        self.lane = Lane(self.parent)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.lane.stop.set()
        self.pool.shutdown(wait=True, cancel_futures=True)

    def submit(self, fn, item, path=None):
        from .task_control import CURRENT

        def run():
            CURRENT.set(None)
            pc.CURRENT.set(self.lane)
            with slot(path, 60 if self.count == 6 else 5):
                self.lane.checkpoint()
                return fn(item)

        return self.pool.submit(copy_context().run, run)

    def result(self, future):
        while not future.done():
            pc.checkpoint()
            wait([future], timeout=0.2)
        pc.checkpoint()
        return future.result()


def ordered(items, fn, count, path=lambda item: None):
    if not high() or count <= 1:
        for item in items:
            yield fn(item)
        return
    from collections import deque

    it = iter(items)
    q = deque()
    with Reads(count) as reads:
        for item in it:
            q.append(reads.submit(fn, item, path(item)))
            if len(q) >= 2 * count:
                yield reads.result(q.popleft())
        while q:
            yield reads.result(q.popleft())


class DirectoryReads:
    def __init__(self, original):
        self.original = original
        self.live = {}
        self.workers = []
        self.local = threading.local()
        self.enabled = high() and hasattr(original, "keywords") and "file_identity" in original.keywords

    def __enter__(self):
        if self.enabled:
            self.pool = Reads(8)
        return self

    def __exit__(self, *exc):
        if self.enabled:
            self.pool.__exit__(*exc)
            for worker in self.workers:
                worker.close()

    def read(self, path):
        from .media_io import MountWorker
        from .scan_timings import ScanTimings

        if not hasattr(self.local, "reader"):
            self.local.reader = MountWorker()
            self.local.reader.outer_pool = True
            self.workers.append(self.local.reader)
        timings = ScanTimings()
        items = self.local.reader.scan_directory(
            path, file_identity=self.original.keywords["file_identity"], timings=timings
        )
        return items, timings.totals()

    def read_inline(self, path):
        items, totals = self.read(path)
        self.original.keywords["timings"].merge(totals)
        return items

    def take(self, path, stack, excluded):
        if not self.enabled:
            return self.original(path)
        if not self.live and not stack:
            with slot(path):
                return self.original(path)
        if path not in self.live:
            if len(self.live) >= 8:
                # Full sibling queue: make room for a deeper DFS branch without
                # submitting a ninth read, or enumerating that directory twice.
                key = next(reversed(self.live))
                if self.live[key].cancel():
                    self.live.pop(key)
                else:
                    while not self.live[key].done():
                        pc.checkpoint()
                        wait([self.live[key]], timeout=0.2)
                    with slot(path):
                        return self.read_inline(path)
            self.live[path] = self.pool.submit(self.read, path, path)
        for key in reversed(stack):
            if len(self.live) >= 8:
                break
            if key not in self.live and not excluded(key):
                self.live[key] = self.pool.submit(self.read, key, key)
        items, totals = self.pool.result(self.live.pop(path))
        self.original.keywords["timings"].merge(totals)
        return items


def listings(paths):
    from .media_io import read_directories

    if not high() or len(paths) < 4:
        yield from read_directories(paths)
        return
    size = min(16, max(1, (len(paths) + 7) // 8))
    chunks = (paths[i : i + size] for i in range(0, len(paths), size))
    for batch in ordered(chunks, lambda group: list(read_directories(group)), 8, lambda group: group[0]):
        yield from batch


_gpu = threading.BoundedSemaphore(3)
_stats = {}


@lru_cache(4)
def adapter(ffmpeg):
    import subprocess, re

    target = os.getenv("PEACH_GPU_NAME", "").strip().lower()
    for i in range(4):
        try:
            r = subprocess.run(
                [
                    ffmpeg,
                    "-hide_banner",
                    "-v",
                    "verbose",
                    "-init_hw_device",
                    "d3d11va=" + f"peach:{i}",
                    "-f",
                    "lavfi",
                    "-i",
                    "color=s=64x64",
                    "-frames:v",
                    "1",
                    "-f",
                    "null",
                    "-",
                ],
                capture_output=True,
                timeout=4,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            device = re.search(rb"Using device [^\n]+", r.stderr, re.I)
            if r.returncode or not device:
                continue
            label = device[0].decode(errors="replace").lower()
            if target in label if target else re.search(r"radeon rx |geforce |intel.*arc ", label):
                return str(i)
        except OSError, subprocess.SubprocessError:
            break
    return ""


def capture(fn, options, ffmpeg, video, *args, **kwargs):
    if not high() or os.name != "nt":
        return fn(ffmpeg, video, *args, decode_options=options, **kwargs)
    from .processing_control import checkpoint

    checkpoint("frame")
    use = False
    key = PureWindowsPath(video).suffix.casefold()
    with _guard:
        stats = _stats.setdefault(key, {"gpu": [], "cpu": [], "off": 0})
    if options and "d3d11va" in options and stats["off"] < time.monotonic():
        device = adapter(ffmpeg)
        use = bool(device) and _gpu.acquire(blocking=False)
    chosen = ("-hwaccel", "d3d11va", "-hwaccel_device", device) if use else ()
    start = time.monotonic()
    try:
        ok = fn(ffmpeg, video, *args, decode_options=chosen, **kwargs)
        elapsed = time.monotonic() - start
        with _guard:
            sample = stats["gpu" if use else "cpu"]
            sample.append(elapsed)
            del sample[:-12]
            if use:
                from statistics import median

                attempts = kwargs.get("diagnostics", {}).get("attempts", [])
                if (
                    not ok
                    or any(not a.get("hardware_decode") for a in attempts)
                    or (
                        min(len(stats["cpu"]), len(stats["gpu"])) >= 4
                        and median(stats["gpu"]) > 1.25 * median(stats["cpu"])
                    )
                ):
                    stats["off"] = time.monotonic() + 300
                    stats["gpu"].clear()
        return ok
    finally:
        if use:
            _gpu.release()
