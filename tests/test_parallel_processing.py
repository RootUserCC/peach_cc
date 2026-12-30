import unittest
from unittest.mock import patch
import tempfile, threading, time, os
from pathlib import Path
from support.ledger import fresh_ledger


class ParallelTests(unittest.TestCase):
    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_slow_head(self):

        from peach import parallel8 as p, processing_control as pc
        from unittest.mock import Mock
        from contextlib import closing

        os.environ["PEACH_PREFETCH"] = "8"
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            ctl = pc.ProcessingControl(root / "ctrl.json")
            current = 0
            peak = 0
            started = []
            finished = []
            commits = []
            ready = threading.Event()
            lock = threading.Lock()

            class Session:
                _factory = True
                _task_evidence = {}
                _task_absent = set()
                misses = Mock()

                def budget_spent(self):
                    return ""

                def close(self):
                    pass

                def collect(self, row, code, *args, **kw):
                    nonlocal current, peak
                    with lock:
                        if len(started) == 23:
                            ready.set()
                        started.append(row["id"])
                        current += 1
                        peak = max(peak, current)
                    if row["id"] == 1:
                        assert ready.wait(8)
                    else:
                        time.sleep(0.04)
                    kw["received"]([row["id"]])
                    with lock:
                        finished.append(row["id"])
                        current -= 1
                    return [], 0

            with ctl.bind(
                "slow",
                active=lambda: True,
                publish=lambda **kw: None,
                db_path=fresh_ledger(root),
                mode="high",
            ):
                data = [
                    (
                        {"id": i, "path": str(root / f"SSIS-{700 + i}.mp4")},
                        f"SSIS-{700 + i}",
                        ["title"],
                        {"metadata"},
                        (),
                    )
                    for i in range(1, 33)
                ]
                with closing(
                    p.Window(Session(), ctl, root, Mock(), Mock(offline=lambda: False), None, Mock(), Mock())
                ) as w:
                    for i, entry in enumerate(data):
                        w.fill(i, data, lambda x: x)
                        w.take(i, entry[0], commits.extend, lambda: True)
                        if i == 0:
                            print(
                                "started by first commit",
                                len(started),
                                "finished before first",
                                finished.index(1),
                                "peak",
                                peak,
                            )
                            assert len(started) == 24 and peak == 8
                    assert commits == list(range(1, 33))
                    print("32 ordered commits PASS")

    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_cache_and_repair(self):

        from peach import junk_visual as j, cover_repair as cr, task_control as tc, artifact_rules
        from types import SimpleNamespace
        from PIL import Image
        import shutil

        with tempfile.TemporaryDirectory() as temp:
            r = Path(temp)
            rel = Path("demo/ab/same.jpg")
            a = r / "Migration/Backup/generated/snapshots" / rel
            b = r / "Data/generated/snapshots" / rel
            for f in [a, b]:
                f.parent.mkdir(parents=True, exist_ok=True)
            Image.new("RGB", (300, 300), "red").save(a)
            shutil.copy2(a, b)
            row = dict(
                id=1, location="local", path="demo", size=7, duration=30, name="demo", snapshot_path=str(b)
            )
            old = str((r / "original") / rel)
            entry = dict(
                version=j.VERSION,
                source=dict(
                    asset=j._asset_identity(row)[:-1] + [old],
                    snapshot=dict(artifact_rules.fingerprint(a), path=old),
                ),
            )
            with patch.dict(
                os.environ,
                PEACH_LEGACY_SNAPSHOTS=str(r / "original"),
                PEACH_DATA_ROOT=str(r / "Data"),
                PEACH_BACKUP_SNAPSHOTS=str(a.parents[2]),
            ):
                assert j.current(row, entry)
                assert not j.current(dict(row, id=2), entry)
                assert not j.current(row, dict(entry, version=0))
                stable = dict(version=j.VERSION, source=j._source(row))
                assert j.current(dict(row, snapshot_path=str(a)), stable)
                Image.new("RGB", (300, 300), "blue").save(b)
                assert not j.current(row, entry) and not j.current(row, stable)
            print("legacy, moved, wrong asset, version, content PASS")
            os.environ["PEACH_PREFETCH"] = "8"
            barrier = threading.Barrier(4, timeout=6)

            def fn(x):
                barrier.wait()
                return x

            tok = tc.CURRENT.set(SimpleNamespace(mode="high"))
            try:
                with patch.object(tc, "checkpoint", lambda *a: None):
                    assert list(cr._repair_map(fn, range(12))) == list(range(12))
            finally:
                tc.CURRENT.reset(tok)
            print("four repair lanes and ordered results PASS")

    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_controls(self):

        from peach import scan_parallel as sp, processing_control as pc, parallel8
        from unittest.mock import Mock
        from contextlib import closing
        from peach.jobs import JobCancelled
        from concurrent.futures import ThreadPoolExecutor

        os.environ["PEACH_PREFETCH"] = "8"
        pressure = patch.object(sp, "_pressure", {})
        pressure.start()
        self.addCleanup(pressure.stop)

        def cap(path):
            lock = threading.Lock()
            counts = [0, 0]

            def worker(i):
                with sp.slot(path):
                    with lock:
                        counts[0] += 1
                        counts[1] = max(counts)
                    time.sleep(0.03)
                    with lock:
                        counts[0] -= 1

            with ThreadPoolExecutor(6) as pool:
                list(pool.map(worker, range(6)))
            return counts[1]

        assert cap("cloudfs/test") == 3
        with sp.slot("cloudfs/test", slow=0.001):
            time.sleep(0.005)
        assert cap("cloudfs/test") == 1
        print("simulated CloudFS cap 3 then 1 PASS")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            control = pc.ProcessingControl(root / "ctrl.json")
            database = fresh_ledger(root)
            with control.bind(
                "lab", active=lambda: True, publish=lambda **kw: None, db_path=database, mode="high"
            ):
                rnd = []
                state = []

                def recipe(i):
                    return (
                        {"id": i, "path": str(root / f"SSIS-{700 + i}.mp4")},
                        f"SSIS-{700 + i}",
                        ["title"],
                        {"metadata"},
                        (),
                    )

                class Session:
                    _factory = True
                    _task_evidence = {}
                    _task_absent = set()
                    misses = Mock()

                    def close(self):
                        pass

                    def budget_spent(self):
                        return ""

                    def collect(self, row, *args, **kw):
                        i = row["id"]
                        if i == 3:
                            raise TimeoutError()
                        for _ in range(12):
                            pc.checkpoint()
                            time.sleep(0.008)
                        kw["received"]([i])
                        return [i], 0

                class Gate:
                    def offline(self):
                        return False

                def window():
                    return parallel8.Window(
                        Session(),
                        control,
                        root,
                        Mock(),
                        Gate(),
                        None,
                        lambda row, msg, **opts: state.append((row["id"], opts["action"])),
                        lambda **kw: None,
                    )

                with closing(window()) as w:
                    data = [recipe(i) for i in (1, 2, 3, 4, 4)]
                    w.fill(0, data, lambda x: x)
                    assert len(w.pending) == 4
                    control.skip_current("lab", 1)
                    w.take(0, data[0][0], rnd.extend, lambda: True)
                    control.request("pause")
                    t = threading.Timer(0.3, lambda: control.request("resume"))
                    t.start()
                    start = time.monotonic()
                    for i in (1, 2, 3):
                        w.take(i, data[i][0], rnd.extend, lambda: True)
                    t.join()
                    assert time.monotonic() - start >= 0.25
                    assert rnd == [2, 4] and state == [(1, "skipped"), (3, "querying_metadata")], (rnd, state)
                    w.fill(4, data, lambda x: x)
                    assert not w.pending
                print("skip/timeout/pause/resume/duplicate isolation PASS")
                try:
                    with closing(window()) as w:
                        w.fill(0, data, lambda x: x)
                        control.request("cancel")
                        w.take(0, data[0][0], rnd.extend, lambda: True)
                except JobCancelled:
                    pass
                else:
                    raise AssertionError
                assert rnd == [2, 4]
                print("cancel stops future commits PASS")

    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_priority(self):
        from pathlib import Path
        import json, time, io, tempfile
        from unittest.mock import patch
        from PIL import Image
        from peach import (
            library_processing as lp,
            priority_sources as ps,
            cover_review as cr,
            scraping_access as sa,
        )
        from peach.http import HttpResponse
        from types import SimpleNamespace
        from contextlib import ExitStack

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        root.mkdir(parents=True, exist_ok=True)
        code = "TEST-123"

        def ignore(*a, **kw):
            pass

        buf = io.BytesIO()
        Image.new("RGB", (900, 1200), "orange").save(buf, "JPEG")

        def run(case, missing, cover, expected):
            with tempfile.TemporaryDirectory(dir=root) as folder, ExitStack() as stack:
                base = Path(folder)
                calls = []
                p = lp.LibraryMetadataProvider(base / "secrets")

                def transport(req, timeout, limit):
                    assert "Cookie" not in req.headers
                    if "/search?" in req.url:
                        calls.append("A")
                        if case == "timeout":
                            raise TimeoutError
                        if case == "forbidden":
                            return HttpResponse(403, {}, b"")
                        found = code + "0" if case == "wrong" else code + "-2" if case == "mismatch" else code
                        row = dict(
                            id=42,
                            dvd_id=found,
                            active=True,
                            title="title",
                            cover=case != "noimage",
                            r2_status="COMPLETE",
                        )
                        body = json.dumps(
                            {"videos": [row, dict(row, id=99)] if case == "ambiguous" else [row]}
                        )
                    elif "/edge/" in req.url:
                        calls.append("G")
                        body = json.dumps(dict(token_v2="dummy", ip="dummy", expires=0, r2_cover=True))
                    else:
                        assert req.url.startswith("https://files.iw01.xyz/covers/42/800.webp?")
                        calls.append("I")
                        return HttpResponse(200, {}, buf.getvalue())
                    return HttpResponse(200, {}, body.encode())

                p.transport = transport
                real = ps.lookup

                def lookup(provider, site, key, deadline):
                    if site == "av01":
                        return real(provider, site, key, deadline)
                    calls.append("J")
                    return {"id": key, "title": "title2", "maker": "test studio"}

                stack.enter_context(patch.object(ps, "lookup", lookup))
                r = lp._RemoteSession(
                    SimpleNamespace(directory=lambda k: base / k),
                    lambda: p,
                    lp._MissCache(base / "miss"),
                    retrying=True,
                )
                r._western_plan = lambda *a: None
                r._chain = lambda *a: ("av01", "r18dev", "javdb")
                r._metadata = lambda *a, **kw: calls.append("M") or []
                r._cover = lambda *a, **kw: calls.append("C") or 0
                stack.enter_context(patch.object(lp, "_scrapes_as_jav", lambda *a: True))
                stack.enter_context(patch.object(lp, "_asks_cover", lambda *a: True))
                target = base / (code + ".jpg")
                if case == "repair":
                    assert cr.sweep(p, target, deadline=time.monotonic() + 40)
                else:
                    batches = []
                    entries, n = r.collect(
                        {},
                        code,
                        missing,
                        base,
                        issue=ignore,
                        update=ignore,
                        received=batches.extend,
                        fetch_cover=cover,
                    )
                    if case == "partial":
                        assert "title" in batches[-1][1]["_priority_filled"]
                assert "".join(calls) == expected, (case, calls)
                if "I" in calls:
                    assert target.is_file()
                print(case, "OK", "".join(calls))

        for case in ["wrong", "timeout", "ambiguous", "forbidden"]:
            run(case, ["title"], False, "AJ")
        run("mismatch", ["title"], False, "AJ")
        run("partial", ["title", "studio"], False, "AJ")
        run("full", ["title"], True, "AGI")
        run("partial-cover", ["title", "studio"], True, "AGIJ")
        run("noimage", ["title"], True, "AJC")
        run("rest", ["title", "release_date"], False, "AJM")
        run("cover", [], True, "AGI")
        run("repair", [], True, "AGI")
        run("local", [], False, "")
        assert not ps.picture("https://evil.test/a.jpg", "av01")
        assert not ps.picture("https://www.av01.tv/a.mp4", "av01")
        assert sa.source_for(ps.BASE) == "av01" and not sa.sends_cookie("av01")
        print("PASS")

        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        gate = Barrier(8, timeout=10)

        def simulate(i):
            code = "SAMPLE-" + str(200 + i)
            trace = []

            def query(provider, site, key, deadline):
                trace.append(site)
                if site == "av01":
                    gate.wait()
                    if i % 2 == 0:
                        return {"id": key, "title": "sample title"}
                    raise TimeoutError()
                return {"id": key, "title": "second"}

            found = []
            provider = SimpleNamespace(query=query)
            ps.first(
                provider,
                code,
                None,
                time.monotonic() + 20,
                needed=lambda: not found,
                accept=lambda s, r: found.append(r),
            )
            assert len(found) == 1 and found[0]["id"] == code
            assert trace == (["av01"] if i % 2 == 0 else ["av01", "javdb"])

        with patch.object(ps, "lookup", lambda p, *args: p.query(p, *args)), ThreadPoolExecutor(8) as pool:
            list(pool.map(simulate, range(8)))
        print("8 independent lanes, ordered fallback OK")

    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_recovery(self):
        from test_metadata_library import (
            without_capacity_reserve,
            PeachConfig,
            LedgerDatabase,
            stub_provider,
            process_library,
        )
        import json

        from peach import library_processing as lp

        os.environ["PEACH_PREFETCH"] = "8"
        with (
            tempfile.TemporaryDirectory() as tmp,
            without_capacity_reserve(),
            patch("peach.image_ocr.ImageReader.read", return_value=[""] * 9),
        ):
            root = Path(tmp)
            media = root / "media"
            media.mkdir()
            for i in range(12):
                (media / f"SSIS-{790 + i}.mp4").write_bytes(b"video")
            db = fresh_ledger(root)
            config = PeachConfig(root, root / "config.toml", present=True, locations={"local": (str(media),)})
            args = (config, db, root / "generated", root / "covers")
            process_library(*args, stage="scan")
            committed = []
            fetched = []

            def report(s):
                if s["current_action"] == "writing_candidates" and s["current_asset_id"] not in committed:
                    committed.append(s["current_asset_id"])
                    if len(committed) == 5:
                        raise InterruptedError("lab interruption")

            def collect(session, row, code, *args, received, **kw):
                fetched.append(row["id"])
                time.sleep(0.04)
                entries = [session._evidence("r18dev", code, {"id": code, "title": "Test " + code})]
                received(entries)
                return entries, 0

            options = dict(
                stage="metadata",
                speed_mode="high",
                provider_factory=stub_provider,
                database=LedgerDatabase(db),
            )
            with patch.object(lp._RemoteSession, "collect", collect):
                try:
                    process_library(*args, **options, report=report)
                except InterruptedError:
                    pass
                state = json.loads(lp.state_path(config).read_text(encoding="utf8"))
                done = {int(v.partition(":")[0]) for v in state["completed_metadata"]}
                assert done and len(done) <= 4, done
                fetched.clear()
                result = process_library(*args, **options, resume_state=state)
                print(
                    "checkpoint",
                    sorted(done),
                    "resume",
                    fetched,
                    "finished",
                    len(result["completed_metadata"]),
                )
                assert not done.intersection(fetched) and len(result["completed_metadata"]) == 12
                assert len(fetched) == len(set(fetched)) == 12 - len(done)
                print("PASS")

    @patch.dict(os.environ, PEACH_PREFETCH="8")
    def test_network(self):

        from peach.parallel8 import Admission
        from peach.scraping_access import SourceTransport, SourceBudgetExhausted, SourcePaused
        from peach.http import HttpRequest, HttpResponse
        from peach.scripting import HostLimiter
        from peach.jav_cover_fetch import HostLimitedTransport
        from concurrent.futures import ThreadPoolExecutor

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            stamps = []

            def wire(request, timeout, limit):
                stamps.append(time.monotonic())
                time.sleep(0.01)
                if "block" in request.url:
                    return HttpResponse(429, {"retry-after": "60"}, b"")
                return HttpResponse(200, {}, b"1234"[:limit])

            def attempt(i):
                tr = SourceTransport(root)
                tr.admission = guard
                tr._transport_for = lambda source: wire
                wrapped = HostLimitedTransport(tr, 0, limiter=limiter)
                try:
                    wrapped(HttpRequest("GET", f"https://site{i}.example/test", {}), 1, 4)
                    return True
                except SourcePaused, SourceBudgetExhausted:
                    return False

            limiter = HostLimiter({}, default_interval=0.05)
            with ThreadPoolExecutor(8) as pool:
                owner = SourceTransport(root, max_requests=5, max_bytes=1000)
                guard = Admission(owner)
                assert sum(pool.map(attempt, [1] * 8)) == 5
                gaps = [round(b - a, 3) for a, b in zip(stamps, stamps[1:])]
                print("5 request cap; same-site gap", gaps)
                assert min(gaps) >= 0.045 and owner.bytes == 20
                owner = SourceTransport(root, max_bytes=17)
                guard = Admission(owner)
                assert sum(pool.map(attempt, range(8))) == 4 and owner.bytes == 16
                print("byte reservation PASS")
                owner = SourceTransport(root, max_seconds=0.01)
                guard = Admission(owner)
                time.sleep(0.03)
                assert not attempt(2)
                print("deadline PASS")
                owner = SourceTransport(root)
                guard = Admission(owner)
                stamps.clear()
                assert not any(pool.map(attempt, ["block"] * 4)) and len(stamps) == 1
                print("429 blocks followers PASS")
