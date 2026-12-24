# https://github.com/apache/arrow/issues/44147
# Constructed: the issue has no code, only screenshots. It says that reading a
# 3.5 GB CSV with pd.read_csv(engine="pyarrow") on Windows 10 leaves memory
# allocated afterwards.
#
# This writes a CSV of about 1 GB (the runners have less memory than the
# reporter's machine), reads it six times with engine="pyarrow", deleting the
# DataFrame each time, and prints process memory and Arrow's own allocation
# count at each step. A second process then does two reads with pandas' default
# C engine as a control.
import gc
import os
import platform
import shutil
import subprocess
import sys
import tempfile

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
from pyarrow import csv

# GH44147_ROWS lets the script be tried out on a small file.
ROWS = int(os.environ.get("GH44147_ROWS", 10_000_000))
PROC = psutil.Process()


def mem():
    """Process memory in MiB: (resident / working set, private / unique)."""
    info = PROC.memory_full_info()
    private = getattr(info, "uss", None) or getattr(info, "private", 0)
    return info.rss / 2**20, private / 2**20


def fmt():
    rss, private = mem()
    return f"rss {rss:6.0f} MiB, private {private:6.0f} MiB, Arrow pool {pa.total_allocated_bytes() / 2**20:5.0f} MiB"


def write_csv(path):
    rng = np.random.default_rng(0)
    table = pa.table({
        "a": rng.integers(0, 10**9, ROWS),
        "b": rng.random(ROWS),
        "c": rng.random(ROWS),
        "d": rng.integers(0, 100, ROWS),
        "e": rng.random(ROWS),
        "f": pa.array(np.char.add("name", (np.arange(ROWS) % 20000).astype(str))),
        "g": rng.random(ROWS),
    })
    csv.write_csv(table, path)


def read_loop(path, engine, reads):
    after_del = []
    for i in range(1, reads + 1):
        df = pd.read_csv(path, engine=engine)
        shape = df.shape
        print(f"read {i} ({engine}): after read  {fmt()}  shape {shape}", flush=True)
        del df
        gc.collect()
        print(f"read {i} ({engine}): after del   {fmt()}", flush=True)
        after_del.append(mem())
    return after_del


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "control":
        print(f"control process start: {fmt()}", flush=True)
        after = read_loop(sys.argv[2], "c", 2)
        print(f"CONTROL after 2 reads + del: rss {after[-1][0]:.0f} MiB, private {after[-1][1]:.0f} MiB", flush=True)
        return

    print("pyarrow", pa.__version__, "| pandas", pd.__version__, "|", platform.platform(),
          "| pool", pa.default_memory_pool().backend_name,
          f"| total RAM {psutil.virtual_memory().total / 2**30:.1f} GiB", flush=True)
    tmp = tempfile.mkdtemp(prefix="gh44147-")
    path = os.path.join(tmp, "data.csv")
    try:
        # Written in a child process so that building the table does not count
        # towards this process's memory.
        subprocess.run([sys.executable, "-c",
                        "import importlib.util, sys;"
                        "spec = importlib.util.spec_from_file_location('m', sys.argv[1]);"
                        "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m);"
                        "m.write_csv(sys.argv[2])", os.path.abspath(__file__), path], check=True)
        size = os.path.getsize(path) / 2**20
        print(f"csv: {size:.0f} MiB, {ROWS} rows, 7 columns", flush=True)
        print(f"start:                      {fmt()}", flush=True)

        after = read_loop(path, "pyarrow", 6)

        pa.default_memory_pool().release_unused()
        gc.collect()
        released = mem()
        print(f"after release_unused():     {fmt()}", flush=True)

        print("--- control: pandas C engine, separate process ---", flush=True)
        out = subprocess.run([sys.executable, os.path.abspath(__file__), "control", path],
                             capture_output=True, text=True)
        print(out.stdout, end="", flush=True)
        if out.returncode != 0:
            print("control failed:", out.stderr[-2000:], flush=True)
        control = [l for l in out.stdout.splitlines() if l.startswith("CONTROL")]

        rss = [round(a[0]) for a in after]
        print(f"RESULT: csv {size:.0f} MiB; rss after del for reads 1-6 (MiB): {rss}; "
              f"Arrow pool after del: {pa.total_allocated_bytes() / 2**20:.0f} MiB; "
              f"rss after release_unused: {released[0]:.0f} MiB; "
              f"{control[0] if control else 'control: no result'}", flush=True)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
