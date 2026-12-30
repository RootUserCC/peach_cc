"""Run Peach from a checkout, with bounded prefetch enabled in high speed mode."""

import os
from pathlib import Path
import runpy
import sys


def main():
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / "src"))
    os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, (str(root / "src"), os.getenv("PYTHONPATH"))))
    for name, value in {
        "PEACH_PREFETCH": "8",
        "OPENCV_FOR_THREADS_NUM": "2",
        "OPENBLAS_NUM_THREADS": "1",
    }.items():
        os.environ.setdefault(name, value)
    for tool in ("ffmpeg", "ffprobe"):
        binary = root / "tools/ffmpeg/bin" / (tool + (".exe" if os.name == "nt" else ""))
        if binary.is_file():
            os.environ.setdefault("PEACH_" + tool.upper(), str(binary))
    if (root / "tools/face-models").is_dir():
        os.environ.setdefault("PEACH_FACE_MODELS", str(root / "tools/face-models"))
    sys.argv[1:1] = ["serve"]
    if not any(x == "--host" or x.startswith("--host=") for x in sys.argv):
        sys.argv.extend(["--host", "127.0.0.1"])
    runpy.run_module("peach", run_name="__main__")


if __name__ == "__main__":
    main()
