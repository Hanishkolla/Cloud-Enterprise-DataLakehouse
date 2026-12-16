"""Run a command and report wall time and peak memory (children RSS).

    python scripts/measure.py -- python -m lakehouse.cli bronze --lake-dir data/lake

Used for the benchmarks in docs/BENCHMARKS.md so numbers are reproducible.
"""
import json
import resource
import subprocess
import sys
import time


def main() -> int:
    if "--" not in sys.argv:
        print(__doc__)
        return 2
    cmd = sys.argv[sys.argv.index("--") + 1:]
    start = time.perf_counter()
    proc = subprocess.run(cmd)
    elapsed = time.perf_counter() - start
    peak_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024  # Linux: KiB
    print(json.dumps({"command": " ".join(cmd), "exit_code": proc.returncode,
                      "wall_seconds": round(elapsed, 2), "peak_rss_mb": round(peak_mb, 1)}), file=sys.stderr)
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
