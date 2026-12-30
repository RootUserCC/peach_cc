"""Optional full and incremental pipeline integration with synthetic media and mock requests."""

import os, tempfile, threading, time, json, subprocess, unittest
from pathlib import Path
from unittest.mock import patch
from test_metadata_library import (
    fresh_ledger,
    PeachConfig,
    LedgerDatabase,
    process_library,
    stub_provider,
    without_capacity_reserve,
)
from peach import library_processing as lp
from peach import (
    media_processing_policy,
    media_probe,
    scan_parallel as sp,
    frame_capture,
    media_io,
    local_poster,
)
from PIL import Image
from contextlib import ExitStack
import sqlite3, shutil


def runlocal(base, n, count=32, inc=False):
    os.environ["PEACH_PREFETCH"] = str(n)
    with tempfile.TemporaryDirectory(dir=base) as folder, without_capacity_reserve(), ExitStack() as stack:
        root = Path(folder)
        media = root / "media"
        media.mkdir()
        for i in range(count):
            sub = media / f"d{i}"
            sub.mkdir()
            video = sub / f"SSIS-{710 + i}.mp4"
            shutil.copyfile(base / "sample.mp4", video)
            video.with_suffix(".nfo").write_text("<movie><title>Test Title</title></movie>", encoding="utf8")
            Image.new("RGB", (480, 640), "teal").save(video.with_suffix(".jpg"))
        db = fresh_ledger(root)
        config = PeachConfig(root, root / "config.toml", present=True, locations={"local": (str(media),)})
        media_processing_policy.save(config.directory("state"), False)
        live = {}
        peak = {}
        lock = threading.Lock()

        def wrap(module, name):
            fn = getattr(module, name)

            def log(*args, **kw):
                tag = name
                if name == "capture_frame":
                    tag = "gpu" if kw.get("input_options") else "cpu"
                with lock:
                    live[tag] = live.get(tag, 0) + 1
                    peak[tag] = max(live[tag], peak.get(tag, 0))
                    for left, right in [
                        ("scan_directory", "measure"),
                        ("collect", "_generate_preview"),
                        ("collect", "read_nfo"),
                        ("collect", "read_jpeg"),
                        ("analyse", "_generate_preview"),
                    ]:
                        if live.get(left) and live.get(right):
                            peak[left + "+" + right] = True
                    if live.get("gpu") and live.get("cpu"):
                        peak["overlap"] = True
                try:
                    return fn(*args, **kw)
                finally:
                    with lock:
                        live[tag] -= 1

            stack.enter_context(patch.object(module, name, log))

        for mod, name in [
            (media_io.MountWorker, "scan_directory"),
            (media_probe, "measure"),
            (lp, "_generate_preview"),
            (frame_capture, "capture_frame"),
            (lp, "read_nfo"),
            (local_poster, "read_jpeg"),
        ]:
            wrap(mod, name)
        from peach import image_ocr, junk_visual

        wrap(image_ocr.ImageReader, "_windows")
        wrap(junk_visual, "analyse")

        def fake(self, row, code, *a, **kw):
            time.sleep(2.4)
            return [], 0

        stack.enter_context(patch.object(lp._RemoteSession, "collect", fake))
        wrap(lp._RemoteSession, "collect")
        stack.enter_context(
            patch.object(
                lp, "_library_stages", return_value=lambda path: {"preview", "probe", "local", "metadata"}
            )
        )
        start = time.monotonic()
        progress = []

        def report(s):
            if s.get("stage_code") and (not progress or progress[-1][0] != s["stage_code"]):
                progress.append((s["stage_code"], round(time.monotonic() - start, 2)))

        result = process_library(
            config,
            db,
            root / "generated",
            root / "covers",
            stage="all",
            incremental=inc,
            speed_mode="high",
            provider_factory=stub_provider,
            database=LedgerDatabase(db),
            report=report,
        )
        elapsed = time.monotonic() - start
        print(
            "local",
            n,
            round(elapsed, 2),
            peak,
            result["issue_count"],
            result["previews"],
            result["probed"],
            result["covers"],
            flush=True,
        )
        print("incremental", inc, flush=True)
        if result["issue_count"]:
            print([v["message_code"] for v in result["issue_preview"]])
        con = sqlite3.connect(db)
        rows = con.execute(
            "select name,width,height,round(duration,2),snapshot_path from asset where medium='video' order by id"
        ).fetchall()
        con.close()
        print("assets", len(rows), "disabled", bool(sp._stats.get(".mp4", {}).get("off")), flush=True)
        assert len(rows) == count and result["previews"] == count and not result["issue_count"]
        cache = sqlite3.connect(db.with_suffix(".junk-visual.sqlite3"))
        recs = cache.execute("SELECT asset_id,payload FROM evidence order by asset_id").fetchall()
        assert len(recs) == count
        for key, raw in recs:
            entry = json.loads(raw)
            entry["version"] = 0
            cache.execute("update evidence set payload=? where asset_id=?", (json.dumps(entry), key))
        cache.commit()

        def repeat():
            return process_library(
                config,
                db,
                root / "generated",
                root / "covers",
                stage="all",
                speed_mode="high",
                provider_factory=stub_provider,
                database=LedgerDatabase(db),
            )

        with patch.object(lp._RemoteSession, "collect", lambda *a, **k: ([], 0)):
            first = repeat()
            print(
                "ocr real",
                peak.get("_windows"),
                "repeat previews",
                first["previews"],
                first["issue_count"],
                flush=True,
            )
            with patch.object(
                image_ocr.ImageReader, "read", side_effect=AssertionError("unexpected OCR")
            ) as reader:
                second = repeat()
                print("valid cache OCR calls", reader.call_count, second["issue_count"], flush=True)
                assert not reader.call_count and not second["issue_count"]
        cache.close()
        assert peak["collect"] == 8
        assert peak.get("collect+_generate_preview") or peak.get("collect+read_nfo")
        sizes = []
        for name, w, h, d, path in rows:
            with Image.open(path) as image:
                sizes.append((name, w, h, d, image.size))
        return sizes


@unittest.skipUnless(
    os.getenv("PEACH_TEST_PIPELINE") == "1" and os.name == "nt", "requires Windows OCR, ffmpeg and ffprobe"
)
class PipelineIntegration(unittest.TestCase):
    @patch.dict(os.environ)
    def test_full_incremental_and_repeat(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            subprocess.run(
                [
                    os.getenv("PEACH_FFMPEG", "ffmpeg"),
                    "-v",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    "testsrc2=size=1920x1080:rate=30",
                    "-t",
                    "5",
                    "-c:v",
                    "libx264",
                    "-threads",
                    "4",
                    "-preset",
                    "veryfast",
                    str(base / "sample.mp4"),
                ],
                check=True,
                timeout=60,
            )
            self.assertEqual(runlocal(base, 8), runlocal(base, 8, inc=True))
