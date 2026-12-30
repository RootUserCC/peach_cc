"""Local experimental bounded lookahead for library processing."""

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from contextvars import Context
from copy import copy
from . import processing_control as pc, processing_traffic as pt


def width(mode):
    try:
        return max(1, min(8, int(os.getenv("PEACH_PREFETCH", "1")))) if mode == "high" else 1
    except ValueError:
        return 1


_site_locks = {}
_site_next = {}


class Admission:
    """Share run counters, but never share browser or authenticated HTTP sessions."""

    def __init__(self, owner):
        self.owner = owner
        self.cv = threading.Condition()
        self.reserved = 0
        self.locks = _site_locks
        self.next = _site_next

    @contextmanager
    def sites(self, names, gap=0):
        lane = pc.CURRENT.get()
        if isinstance(lane, Lane):
            start = time.monotonic()
            paused = lane.task_clock.paused_seconds
        with ExitStack() as stack:
            for name in sorted(set(names)):
                with self.cv:
                    lock = self.locks.setdefault(name, threading.RLock())
                while not lock.acquire(timeout=0.2):
                    pc.checkpoint()
                stack.callback(lock.release)
                while self.next.get(name, 0) > time.monotonic():
                    pc.checkpoint()
                    time.sleep(0.1)
            pc.checkpoint()
            if isinstance(lane, Lane):
                # Only discount admission from per-film action time. The run
                # budget continues to tick while a site is busy.
                elapsed = time.monotonic() - start
                lane.queue_seconds += max(0, elapsed - (lane.task_clock.paused_seconds - paused))
            try:
                yield
            finally:
                if gap:
                    for name in names:
                        self.next[name] = time.monotonic() + gap

    def exhausted(self):
        # The owner's ActiveDeadline reads the UI skip flag. A worker must
        # never consume another film's skip, even during a quota check.
        from .scraping_access import BUDGET_SPENT

        owner = self.owner
        if owner.max_requests and owner.requests >= owner.max_requests:
            return BUDGET_SPENT["requests"]
        if owner.max_bytes and owner.bytes >= owner.max_bytes:
            return BUDGET_SPENT["bytes"]
        deadline = owner.deadline
        if isinstance(deadline, pc.ActiveDeadline):
            from .task_control import CURRENT as task_current

            control = pc.CURRENT.get() or task_current.get()
            clock = control.task_clock if isinstance(control, Lane) else control or deadline.control
            deadline = float(deadline) + clock.paused_seconds - deadline.paused
        if deadline and time.monotonic() >= deadline:
            return BUDGET_SPENT["seconds"]
        return ""

    def request(self, transport, request, timeout, limit):
        from .scraping_access import SourceBudgetExhausted, BUDGET_SPENT, source_for, hostname_of

        owner = self.owner
        key = source_for(request.url) or hostname_of(request.url)
        with self.sites([key]):
            if limiter := getattr(transport, "parallel_limiter", None):
                limiter.wait(request.url)
            while True:
                pc.checkpoint()
                with self.cv:
                    reason = self.exhausted()
                    if reason:
                        raise SourceBudgetExhausted(reason)
                    available = owner.max_bytes - owner.bytes - self.reserved
                    if owner.max_bytes and available <= limit and self.reserved:
                        self.cv.wait(0.2)
                        continue
                    if owner.max_bytes:
                        limit = min(limit, available - 1)
                        if limit <= 0:
                            raise SourceBudgetExhausted(BUDGET_SPENT["bytes"])
                    self.reserved += limit + 1
                    owner.requests += 1
                    break
            before = transport.bytes
            previous = transport.requests
            try:
                return transport._single_request(request, timeout, limit)
            finally:
                with self.cv:
                    if transport.requests == previous:
                        owner.requests -= 1
                    owner.bytes += transport.bytes - before
                    self.reserved -= limit + 1
                    self.cv.notify_all()


class TaskClock:
    def __init__(self, lane):
        self.lane = lane

    @property
    def paused_seconds(self):
        lane = self.lane
        return lane.parent.paused_seconds + (lane.task.paused_seconds if lane.task else 0)

    def check_item(self):
        self.lane.checkpoint()


class Lane:
    """Only the foreground thread advances the UI, pause clock, and item cursor."""

    def __init__(self, parent):
        self.parent = parent
        self.stop = threading.Event()
        self.events = []
        self.status = {}
        self.mode = "high"
        from .task_control import CURRENT

        self.task = CURRENT.get()
        self.queue_seconds = 0.0
        self.task_clock = TaskClock(self)

    @property
    def paused_seconds(self):
        return self.task_clock.paused_seconds + self.queue_seconds

    def checkpoint(self, kind="work"):
        while True:
            if self.stop.is_set():
                raise pc.ItemSkipped("prefetch discarded")
            if not self.parent.paused and not getattr(self.task, "_paused_at", None):
                return
            self.stop.wait(0.1)

    def check_item(self):
        self.checkpoint()

    def add(self, key, amount):
        self.events.append(("add", (key, amount), {}))

    def mark(self, key, reason):
        self.events.append(("mark", (key, reason), {}))

    def update(self, **values):
        self.status = {**self.status, **values}
        self.checkpoint()

    def issue(self, *args, **kwargs):
        self.events.append(("issue", args, kwargs))

    def receive(self, entries):
        self.events.append(("publish", (list(entries),), {}))

    def run(self, session, spec, root):
        pc.CURRENT.set(self)
        pt.CURRENT.set(self)
        row, code, missing, allowed, answered = spec
        try:
            self.checkpoint()
            return session.collect(
                row,
                code,
                missing if "metadata" in allowed else [],
                root,
                update=self.update,
                issue=self.issue,
                received=self.receive,
                answered=answered,
                fetch_cover="cover" in allowed,
            )
        finally:
            session.close()


class MissJournal:
    def __init__(self, original):
        self.fresh = original.fresh
        self.records = []

    def record(self, source, code):
        self.records.append((source, code))


class Window:
    def __init__(self, remote, control, root, traffic, gate, budget, issue, update):
        self.remote, self.control, self.root = remote, control, root
        self.traffic, self.gate, self.budget = traffic, gate, budget
        self.issue, self.update = issue, update
        self.pool = ThreadPoolExecutor(8, thread_name_prefix="Peach8")
        self.pending = {}
        self.keys = set()
        self.seen = set()
        self.admission = None

    def close(self):
        for _, lane, _, _ in self.pending.values():
            lane.stop.set()
        self.pool.shutdown(wait=True, cancel_futures=True)

    def fill(self, position, prepared, plan):
        from . import library_processing as lp

        size = width(self.control.mode) if self.control else 1
        if size <= 1 or self.gate.offline():
            return
        self.refill = (position, prepared, plan)
        free = size - sum(not f.done() for f, *_ in self.pending.values())
        for index in range(
            position + len(self.pending),
            min(position + size * 3, position + len(self.pending) + free, len(prepared)),
        ):
            row, code, missing, allowed, answered = spec = plan(prepared[index])
            if (
                not code
                or code.casefold() in self.seen
                or code.casefold() in self.keys
                or not allowed & {"metadata", "cover"}
                or lp.western_artwork.scene_identity(row) is not None
                or not lp._scrapes_as_jav(row, code)
            ):
                break
            if self.admission is None and not self.remote._factory:
                self.admission = Admission(self.remote.provider().transport.inner)
            if self.remote.budget_spent():
                break
            lane = Lane(self.control)
            session = copy(self.remote)
            session._provider = None
            session._task_absent = set()
            session._task_evidence = {}
            session._rejected_catalogs = set()
            session.misses = MissJournal(self.remote.misses)
            if self.admission:
                provider = session.provider()
                provider.admission = self.admission
                inner = provider.transport.inner
                inner.admission = self.admission
                deadline = self.admission.owner.deadline
                inner.deadline = (
                    pc.ActiveDeadline(float(deadline), lane.task_clock, deadline.paused)
                    if isinstance(deadline, pc.ActiveDeadline)
                    else deadline
                )
            future = self.pool.submit(Context().run, lane.run, session, spec, self.root)
            self.pending[index] = (future, lane, session, code)
            self.keys.add(code.casefold())

    def take(self, index, row, publish, succeeded):
        from .library_processing import phrase, _raise_task_failure

        future, lane, session, code = self.pending[index]
        last = None
        self.traffic.start_metadata(code)
        try:
            try:
                with pc.processing_item(row["id"]):
                    while not future.done():
                        pc.checkpoint()
                        self.fill(*self.refill)
                        lane.mode = self.control.mode
                        if lane.status and last is not lane.status:
                            last = lane.status
                            self.update(**last)
                        wait([future], timeout=0.2)
                    pc.checkpoint()
                    result = future.result()
            except pc.ItemSkipped:
                lane.stop.set()
                wait([future])
                for kind, args, kw in lane.events:
                    if kind == "publish":
                        publish(*args)
                self.issue(
                    row, phrase("errors.libraryProcessing.itemSkipped"), action="skipped", retryable=True
                )
                return [], 0
            except Exception as exc:
                _raise_task_failure(exc)
                if not isinstance(exc, (TimeoutError, ConnectionError)):
                    raise
                self.issue(
                    row,
                    phrase("errors.libraryProcessing.deadlineRetryLater"),
                    action="querying_metadata",
                    retryable=True,
                )
                return [], 0
            finally:
                for kind, args, kw in lane.events:
                    if kind in ("add", "mark"):
                        getattr(self.traffic, kind)(*args, **kw)
            for args in session.misses.records:
                self.remote.misses.record(*args)
            self.remote._task_absent.update(session._task_absent)
            self.remote._task_evidence.update(session._task_evidence)
            for kind, args, kw in lane.events:
                if kind == "publish":
                    publish(*args)
                elif kind == "issue":
                    self.issue(*args, **kw)
            return result
        finally:
            lane.stop.set()
            self.pending.pop(index)
            self.keys.remove(code.casefold())
            self.seen.add(code.casefold())
            self.traffic.finish_work("metadata", code, successful=succeeded())
            self.update(current_source=None)
