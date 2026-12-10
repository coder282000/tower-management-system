"""Milestone 12, part A: TowerFS, our small distributed file system (NameNode, chunk servers, replication, placement, repair).

Owner: Kelvin Oluchina
Service: services/dfs.py (NameNode namespace + soft-state locations, chunk servers, client put/get, placement, re-replication).

Run:
    python3 -m experiments.week12_tower_fs --quick          python3 -m experiments.week12_tower_fs --part dfs_io,dfs_failure
    (the narrated demo: python3 -m experiments.week12_capstone --demo)

You should be able to explain:
  - How a file is written (plan from the NameNode, parallel synchronous replication, commit) and read (locate, failover between replicas)
  - Replication costs writes, not reads (H12.1)
  - Failure: heartbeats, dead-after, re-replication, storage MTTR; why rf=2 survives a second failure only because of the repair (H12.2)
  - Placement: round robin against local-first (the HDFS default)
  - Limits: single NameNode, no standby; compare with the real HDFS (scripts/hdfs_io.sh, run by the team leader)

Part of the Milestone 11/12 code split. The shared helpers live in experiments/_m11.py and the orchestration (run, summary, demo)
in experiments/week11_rpc_dsm.py (team leader).
"""
import asyncio
import statistics
import time
from experiments._lab import (Lab, ms, pct)
from experiments._m11 import (control_clients, f, val, write_csv)
from experiments._m12 import (SERVERS)

PARTS = ("dfs_io", "dfs_placement", "dfs_failure")


# ============================================================================ TowerFS experiments
def dfs_lab(tag="m12dfs", rf=2):
    return Lab(tag, managers=4, base_port=27000,
               cfg_extra={"dfs": {"enabled": True, "servers": SERVERS, "rf": rf, "chunk_kb": 256, "placement": "round_robin",
                                  "dead_after": 1.5, "monitor_s": 0.5, "rereplicate": True}})


async def dfs_reset(lab, rc, rereplicate=True, placement="round_robin"):
    await asyncio.gather(*(rc[n].call("dfs.reset") for n in lab.names))
    await rc["core"].call("dfs.config", rereplicate=rereplicate, placement=placement)


async def part_dfs_io(lab, rc, trials, n=3, sizes=(64, 1024, 8192)):
    rows = []
    for trial in range(trials):
        for client in ("mgr1", "core"):
            for size in sizes:
                for rf in (1, 2, 3):
                    await dfs_reset(lab, rc)
                    wl, rl = [], []
                    for i in range(n):
                        r = (await rc[client].call("dfs.put_file", path=f"/io/{i}", size_kb=size, rf=rf))["result"]
                        wl.append(r["lat"])
                    for i in range(n):
                        r = (await rc[client].call("dfs.get_file", path=f"/io/{i}"))["result"]
                        rl.append(r["lat"])
                    rows.append({"trial": trial, "client": client, "size_kb": size, "rf": rf, "write_ms": ms(statistics.mean(wl)),
                                 "read_ms": ms(statistics.mean(rl)), "write_MBps": round(size / 1024 / statistics.mean(wl), 2),
                                 "read_MBps": round(size / 1024 / statistics.mean(rl), 2)})
        print(f"  dfs_io trial {trial}: done", flush=True)
    return rows


async def part_dfs_placement(lab, rc, trials, n=8):
    rows = []
    for trial in range(trials):
        for placement in ("round_robin", "local_first"):
            await dfs_reset(lab, rc, placement=placement)
            wl = [(await rc["mgr1"].call("dfs.put_file", path=f"/p/{i}", size_kb=1024, rf=2))["result"]["lat"] for i in range(n)]
            st = (await rc["mgr1"].call("dfs.nn_stats"))["result"]
            rows.append({"trial": trial, "placement": placement, "write_ms": ms(statistics.mean(wl)), "write_p95_ms": ms(pct(wl, 0.95))})
        print(f"  dfs_placement trial {trial}: done", flush=True)
    return rows


async def part_dfs_failure(lab, rc, trials, files=12):
    rows = []
    for trial in range(trials):
        for rf in (1, 2, 3):
            for rerep in (True, False):
                await lab.reset()
                await dfs_reset(lab, rc, rereplicate=rerep)
                for i in range(files):
                    await rc["core"].call("dfs.put_file", path=f"/f/{i}", size_kb=512, rf=rf)
                reads, stop = [], asyncio.Event()

                async def reader():
                    i = 0
                    while not stop.is_set():
                        t = time.time()
                        r = await rc["core"].call("dfs.get_file", path=f"/f/{i % files}")
                        x = r["result"] or {}
                        reads.append((t, bool(r["ok"] and x.get("ok")), x.get("lat", 0), x.get("failovers", 0)))
                        i += 1
                        await asyncio.sleep(0.1)

                task = asyncio.create_task(reader())
                await asyncio.sleep(1.0)
                t_kill = time.time()
                lab.kill("mgr2")
                mttr, peak = None, 0
                while time.time() - t_kill < 8.0:
                    st = (await rc["core"].call("dfs.nn_stats"))["result"]
                    peak = max(peak, st["under_replicated"])
                    if st["dead"] and st["under_replicated"] == 0 and st["rereplicated"] > 0 and mttr is None:
                        mttr = time.time() - t_kill
                        break
                    await asyncio.sleep(0.2)
                await asyncio.sleep(max(0.0, t_kill + 8.0 - time.time()))
                st1 = (await rc["core"].call("dfs.nn_stats"))["result"]
                during = [x for x in reads if x[0] >= t_kill]
                lab.kill("mgr3")                                                   # the SECOND failure
                await asyncio.sleep(2.5)
                st2 = (await rc["core"].call("dfs.nn_stats"))["result"]
                stop.set()
                await task
                readable = 0
                for i in range(files):
                    r = await rc["core"].call("dfs.get_file", path=f"/f/{i}")
                    readable += int(bool(r["ok"] and (r["result"] or {}).get("ok")))
                rows.append({"trial": trial, "rf": rf, "rereplicate": int(rerep),
                             "read_ok_pct_during": round(100 * sum(x[1] for x in during) / max(1, len(during)), 1),
                             "read_mean_ms_during": ms(statistics.mean(x[2] for x in during if x[1])) if any(x[1] for x in during) else None,
                             "failovers_during": sum(x[3] for x in during), "under_replicated_peak": peak,
                             "mttr_s": round(mttr, 2) if mttr is not None else None, "rereplicated": st1["rereplicated"],
                             "lost_after_first": st1["lost"], "lost_after_second": st2["lost"], "files_readable_after_second": readable,
                             "files": files})
        print(f"  dfs_failure trial {trial}: done", flush=True)
    await lab.reset()
    return rows


SPEC = {'dfs_io': (('client', 'size_kb', 'rf'), ('write_ms', 'read_ms', 'write_MBps', 'read_MBps')),
 'dfs_placement': (('placement',), ('write_ms', 'write_p95_ms')),
 'dfs_failure': (('rf', 'rereplicate'),
                 ('read_ok_pct_during',
                  'read_mean_ms_during',
                  'failovers_during',
                  'under_replicated_peak',
                  'mttr_s',
                  'lost_after_first',
                  'lost_after_second',
                  'files_readable_after_second'))}


def judge(S, add):
    """Hypotheses H12.1 and H12.2."""
    A = S.get("dfs_io")
    if A:
        w1, w3 = val(A, "write_ms_mean", client="core", size_kb=1024, rf=1), val(A, "write_ms_mean", client="core", size_kb=1024, rf=3)
        r1, r3 = val(A, "read_ms_mean", client="core", size_kb=1024, rf=1), val(A, "read_ms_mean", client="core", size_kb=1024, rf=3)
        add("H12.1", None if None in (w1, w3, r1, r3) else (w3 >= 1.2 * w1 and abs(r3 - r1) <= 0.25 * r1),
            f"1 MB from a non-server client: write rf1 {f(w1, 1)} -> rf3 {f(w3, 1)} ms; read rf1 {f(r1, 1)} -> rf3 {f(r3, 1)} ms")

    B = S.get("dfs_failure")
    if B:
        g1 = val(B, "lost_after_first_mean", rf=1, rereplicate=1)
        a = val(B, "lost_after_second_mean", rf=2, rereplicate=0)
        b = val(B, "lost_after_second_mean", rf=2, rereplicate=1)
        m = val(B, "mttr_s_mean", rf=2, rereplicate=1)
        add("H12.2", None if None in (g1, a, b, m) else (g1 > 0 and a > 0 and b == 0 and m < 4),
            f"lost chunks: rf1 after the 1st failure {f(g1, 1)}; rf2 after the 2nd failure without repair {f(a, 1)}, with repair {f(b, 1)}; storage MTTR (rf2) {f(m, 2)} s")


async def run_fs(parts, trials, quick):
    """Run the TowerFS parts on one cluster and return their raw rows."""
    raw = {}
    dparts = [p for p in parts if p.startswith("dfs")]
    if dparts:
        async with dfs_lab() as lab:
            rc = control_clients(lab)
            runners = {"dfs_io": lambda: part_dfs_io(lab, rc, trials, 2 if quick else 3, (64, 1024) if quick else (64, 1024, 8192)),
                       "dfs_placement": lambda: part_dfs_placement(lab, rc, trials, 5 if quick else 8),
                       "dfs_failure": lambda: part_dfs_failure(lab, rc, trials)}
            for p in dparts:
                print(f"== part {p}", flush=True)
                t = time.time()
                raw[p] = await runners[p]()
                print(f"   {p} took {time.time() - t:.0f} s", flush=True)
                write_csv(f"results/week12_{p}.csv", raw[p])
    return raw


if __name__ == "__main__":
    from experiments.week12_capstone import cli
    cli(PARTS)
