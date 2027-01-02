"""Claim (README): 'Multiple processes can write without corruption'; OCC 'scales
linearly'. Tests the metadata lock in BOTH directions: writers are excluded while
another holds it (no lost update) AND every writer eventually completes (no
deadlock / lock timeout). Also measures commit latency under contention.
Tunables: AUDIT_PROCS (default 8), AUDIT_APPENDS per process (default 25),
AUDIT_MAX_P99_SECONDS (default 5), AUDIT_MAX_SECONDS for the slowest append (default 10, #121).
The report names the CPU time and the longest wait for the table lock of each writer, which
shows whether a slow append waited for other writers or for the machine.
"""
import multiprocessing as mp
import os
import sys
import tempfile
import time

import _harness as H

H.local_env()
H.quiet_logs()

N_PROCS = int(os.environ.get("AUDIT_PROCS", "8"))
N_APPENDS = int(os.environ.get("AUDIT_APPENDS", "25"))
MAX_P99 = float(os.environ.get("AUDIT_MAX_P99_SECONDS", "5"))
MAX_SLOWEST = float(os.environ.get("AUDIT_MAX_SECONDS", "10"))


def record_lock_waits(provider, waits):
    acquire = provider.acquire

    def timed(*args, **kwargs):
        started = time.perf_counter()
        try:
            return acquire(*args, **kwargs)
        finally:
            waits.append(time.perf_counter() - started)

    provider.acquire = timed


def worker(args):
    path, wid, n = args
    import logging

    logging.getLogger("datashard").setLevel(logging.ERROR)
    if H.SRC not in sys.path:
        sys.path.insert(0, H.SRC)
    from datashard import load_table

    t = load_table(path)
    schema = H.simple_schema()
    lat, errors, waits = [], [], []
    record_lock_waits(t.metadata_manager.lock_provider, waits)
    cpu = time.process_time()
    for i in range(n):
        t0 = time.perf_counter()
        try:
            t.append_records([{"id": wid * 100000 + i, "name": f"w{wid}", "value": float(i)}], schema)
        except Exception as e:  # noqa: BLE001
            errors.append(f"{type(e).__name__}: {str(e)[:80]}")
        lat.append(time.perf_counter() - t0)
    return wid, lat, errors, time.process_time() - cpu, waits


if __name__ == "__main__":
    from datashard import create_table, load_table

    tmp = tempfile.mkdtemp(prefix="audit_mp_")
    path = os.path.join(tmp, "t")
    create_table(path, H.simple_schema())
    ctx = mp.get_context("spawn")
    t0 = time.perf_counter()
    with ctx.Pool(N_PROCS) as pool:
        results = pool.map(worker, [(path, w, N_APPENDS) for w in range(N_PROCS)])
    elapsed = time.perf_counter() - t0
    all_lat = sorted(x for _, lat, *_ in results for x in lat)
    errors = [e for _, _, errs, *_ in results for e in errs]
    t = load_table(path)
    rows, snaps, scanned = t.row_count(), len(t.snapshots()), len(t.scan())
    expected = N_PROCS * N_APPENDS
    p50 = all_lat[len(all_lat) // 2]
    p99 = all_lat[min(len(all_lat) - 1, int(len(all_lat) * 0.99))]
    H.report(
        "no-lost-commits-under-multiprocess-contention",
        rows == expected and snaps == expected and scanned == expected and not errors,
        f"{N_PROCS} procs x {N_APPENDS} appends: rows={rows} snapshots={snaps} scanned={scanned} "
        f"expected={expected} errors={len(errors)} {errors[:2]}",
    )
    H.report(
        "commit-latency-under-contention",
        p99 < MAX_P99,
        f"elapsed={elapsed:.1f}s throughput={expected / elapsed:.1f} commits/s p50={p50 * 1000:.0f}ms "
        f"p99={p99 * 1000:.0f}ms (limit {MAX_P99:.0f}s) max={all_lat[-1] * 1000:.0f}ms",
    )
    for wid, lat, _errs, cpu, waits in sorted(results):
        print(
            f"  writer {wid:2}: wall={sum(lat):.1f}s cpu={cpu:.1f}s slowest append={max(lat):.1f}s "
            f"lock waits={len(waits)} sum={sum(waits):.1f}s longest={max(waits, default=0.0):.1f}s"
        )
    print(f"  load of the machine: {os.getloadavg()}, CPUs: {os.cpu_count()}")
    H.report("no-writer-starves", all_lat[-1] <= MAX_SLOWEST,
             f"slowest append {all_lat[-1]:.1f}s (limit {MAX_SLOWEST:.0f}s)")
    H.finish()
