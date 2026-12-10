"""Milestone 12, part B: the telecom capstone pipeline, the whole system end to end, baseline against proposed.

Owner: Tebby Manyala
Runs sites -> correlation -> incident -> shared status -> users read through RPC -> core archives into TowerFS, under 14 configurations.
Also behind it: emulated bandwidth (comms/transport.py Link) and publish_status (nodes/node.py).

Run:
    python3 -m experiments.week12_pipeline --quick          python3 -m experiments.week12_pipeline --only default,loss0.15
    (the narrated demo: python3 -m experiments.week12_capstone --demo)

You should be able to explain:
  - Baseline = host-based, no fault tolerance, RPC per request, nocache, TowerFS with 1 copy. Proposed = integrated, Milestone 7 fault tolerance, batched RPC, leases, 2 copies
  - One factor changes at a time: sites, loss, bandwidth, request rate, data volume, manager crash, CPU capacity
  - What is measured: coverage, detection latency, user read latency and jitter, stale reads, CPU, bandwidth, jobs refused, archive readable (H12.3 to H12.9)
  - H12.3 is NOT supported in our data: the proposed system sends more bandwidth (failure detection, replication, acknowledgements). Say so
  - Limits: one machine and one vCPU, one trial per cell, synthetic archived padding, bandwidth is a per-message delay

Part of the Milestone 11/12 code split. The shared helpers live in experiments/_m11.py and the orchestration (run, summary, demo)
in experiments/week11_rpc_dsm.py (team leader).
"""
import asyncio
import os
import random
import statistics
import time
from experiments._lab import Lab, drive, ms, pct
from experiments.week7_faulttolerance import DEFAULTS as FT_DEFAULTS
from services.rpc import BatchingClient, RpcClient
from experiments._m11 import (check_consistency, f, val, write_csv)
from experiments._m12 import (SERVERS, load_raw)

PARTS = ("pipeline",)
DEF = {"sites": 8, "loss": 0.0, "bw": 0, "rate": 60, "vol": 64, "crash": 0, "cpu": 100}
SWEEPS = (("sites", (4, 16)), ("loss", (0.05, 0.15)), ("bw", (1000, 256)), ("rate", (20, 120)), ("vol", (4, 512)),
          ("crash", (1,)), ("cpu", (25, 50)))
_runs = [0]


# ============================================================================ the capstone pipeline
def settings(system, p):
    prop = system == "proposed"
    mgrs = [f"mgr{i + 1}" for i in range(4)]
    cfg = {"sensor_interval": 0.25, "trace_faults": True, "publish_status": True, "archive_interval": 2.0,
           "correlation_tier": "integrated" if prop else "core",
           "link": {"delay_ms": 5, "jitter_ms": 2, "loss": p["loss"], "bw_kbps": p["bw"]},
           "dsm": {"enabled": True, "homes": mgrs, "protocol": "invalidate" if prop else "nocache", "lease_s": 2.0},
           "dfs": {"enabled": True, "servers": SERVERS, "rf": 2 if prop else 1, "chunk_kb": 256, "rereplicate": prop,
                   "archive_kb": p["vol"], "archive_rf": 2 if prop else 1, "dead_after": 1.5, "monitor_s": 0.5}}
    if prop:
        cfg["ft"] = {"mode": "proposed", **FT_DEFAULTS}
    return cfg


async def run_pipeline(system, name, p, trial, dur=14.0, warm=2.0):
    _runs[0] += 1                                  # a new port block for every run, so a run that failed cannot block the next one
    lab = Lab(f"m12{system[0]}{name}{trial}", managers=4, sites=p["sites"], base_port=20000 + 1000 * (_runs[0] % 6), cfg_extra=settings(system, p))
    for nd in lab.cfg["nodes"]:
        nd["cpu"] = p["cpu"]
    row = {"trial": trial, "system": system, "config": name, **{k: p[k] for k in DEF}}
    async with lab:
        cl = lab.client
        rc = {"core": RpcClient(cl, "core", sem="amo", timeout=5.0, retries=8)}   # survives the emulated message loss
        rng = random.Random(7 + trial)
        user_rpc = RpcClient(cl, "core", sem="amo", timeout=0.3, retries=5)
        call = BatchingClient(user_rpc, 0.005, 32).call if system == "proposed" else user_rpc.call
        t_start = time.time() + 0.5
        recs = []

        async def user_op(i, t):
            nm = f"status/site{rng.randrange(p['sites']) + 1}"
            r = await call("dsm.read", name=nm)
            x = r.get("result") or {}
            ts = t_start + t
            recs.append(["r", nm, ts, ts + r["lat"], x.get("v"), int(bool(r["ok"] and x.get("ok", True))), int(bool(x.get("hit"))), "user"])
            return {"ok": r["ok"], "lat": r["lat"]}

        async def job_op(i, t):
            await cl.send("core", cl.msg("core", "SPAWN_REQUEST", {"job_id": f"j{i}", "cpu": 20, "mem": 32, "burst": 1.0, "prio": 5,
                                                                    "client": "client", "submit_ts": time.time()}), wait_reply=True, emulate=False)
            return {"ok": True, "lat": 0}

        async def crasher():
            await asyncio.sleep(0.5 + 6.0)
            lab.kill("mgr1")

        tasks = [drive(p["rate"], dur, user_op, t0=t_start), drive(10, dur, job_op, t0=t_start)]
        if p["crash"]:
            tasks.append(crasher())
        res = await asyncio.gather(*tasks)
        users = res[0]
        await asyncio.sleep(2.5)                                                   # let the last jobs and archive writes finish
        t_end = time.time()
        # ---- performance
        lat = [u["lat"] for u in users if u["ok"]]
        row.update(user_ok_pct=round(100 * len(lat) / len(users), 1), user_mean_ms=ms(statistics.mean(lat)) if lat else None,
                   user_p95_ms=ms(pct(lat, 0.95)), user_jitter_ms=ms(statistics.stdev(lat)) if len(lat) > 1 else None,
                   user_throughput=round(len(lat) / dur, 1))
        # ---- detection latency and coverage from the logs
        faults = {}
        for s in lab.sites:
            for e in lab.events(s, ("sensor_fault",)):
                if t_start + warm <= e["ts"] <= t_start + dur - 3:
                    faults[e["fid"]] = e["ts"]
        seen = {}
        for e in lab.events("core", ("incident_escalated", "correlated_incident")):
            if e.get("fid") and e["fid"] in faults and e["fid"] not in seen:
                seen[e["fid"]] = e["ts"]
        dl = [seen[k] - faults[k] for k in seen]
        row.update(episodes=len(faults), coverage_pct=round(100 * len(seen) / max(1, len(faults)), 1),
                   detect_mean_ms=ms(statistics.mean(dl)) if dl else None, detect_p95_ms=ms(pct(dl, 0.95)))
        # ---- consistency of the status variables
        writes = []
        for n in lab.names:
            for e in lab.events(n, ("status_write",)):
                if e.get("ok"):
                    writes.append(["w", f"status/{e['site']}", e["ts"], e["ts"], e["v"], 1, 0, n])
        chk = check_consistency(recs + writes)
        row.update(status_writes=len(writes), stale_reads=chk["stale_reads"], stale_pct=round(100 * chk["stale_reads"] / max(1, chk["reads"]), 2),
                   cache_hit_pct=round(100 * sum(r[6] for r in recs) / max(1, len(recs)), 1))
        # ---- resources
        sts = [s for s in [await lab.stats(n) for n in lab.names] if s]
        cpu = [s["cpu_mean"] for s in sts]
        link_b = sum(s["link_bytes"] for s in sts) + cl.link.bytes
        row.update(cpu_mean_pct=round(statistics.mean(cpu), 2), cpu_max_pct=round(max(cpu), 2),
                   core_cpu_pct=round(next(s["cpu_mean"] for s in sts if s["node"] == "core"), 2),
                   rss_max_mb=round(max(s["rss_max_mb"] for s in sts), 1), bw_used_kbps=round(link_b * 8 / 1000 / (t_end - t_start), 1),
                   coord_msgs_per_s=round(sum(s["coord_msgs"] for s in sts) / (t_end - t_start), 2))
        # ---- jobs
        issued = sum(1 for k in range(int(10 * dur)))
        done = [v[1].get("status") for v in cl.done.values()]
        row.update(job_ok_pct=round(100 * sum(1 for d in done if d == "ok") / issued, 1), job_refused_pct=round(100 * sum(1 for d in done if d == "refused") / issued, 1))
        # ---- storage
        arch = [e for e in lab.events("core", ("dfs_archive",))]
        al = [e["lat"] for e in arch if e["ok"]]
        st = (await rc["core"].call("dfs.nn_stats"))["result"]
        readable = 0
        for k in range(1, len(arch) + 1):
            r = await rc["core"].call("dfs.get_file", path=f"/archive/snap-{k}")
            readable += int(bool(r["ok"] and (r["result"] or {}).get("ok")))
        row.update(archive_files=len(arch), archive_ok_pct=round(100 * len(al) / max(1, len(arch)), 1), archive_write_ms=ms(statistics.mean(al)) if al else None,
                   archive_readable_pct=round(100 * readable / max(1, len(arch)), 1), lost_chunks=st["lost"], rereplicated=st["rereplicated"])
    return row


def pipeline_configs(quick):
    cfgs = [("default", dict(DEF))]
    for k, vals in SWEEPS:
        for v in (vals[-1:] if quick else vals):
            cfgs.append((f"{k}{v}", {**DEF, k: v}))
    return cfgs


async def part_pipeline(trials, quick, only=None):
    rows = []
    cfgs = pipeline_configs(quick)
    if only:                                                  # run some configurations now, keep the rows saved by earlier chunks
        cfgs = [c for c in cfgs if c[0] in only]
        old = load_raw().get("pipeline", [])
        rows = [r for r in old if r["config"] not in only]
    for trial in range(trials):
        for name, p in cfgs:
            for system in ("baseline", "proposed"):
                t = time.time()
                try:
                    rows.append(await run_pipeline(system, name, p, trial, 9.0 if quick else 14.0))
                except Exception as e:                                           # one failed cell must not lose the others
                    print(f"  !! {system} {name} failed: {type(e).__name__}: {e}", flush=True)
                    os.system('pkill -f "nodes[.]run"')
                    await asyncio.sleep(3)
                    continue
                write_csv("results/week12_pipeline.csv", rows)
                print(f"  {system:8} {name:10} {time.time() - t:4.0f} s  coverage {rows[-1]['coverage_pct']}%  user {rows[-1]['user_mean_ms']} ms", flush=True)
    return rows


SPEC = {'pipeline': (('system', 'config'),
              ('coverage_pct',
               'detect_mean_ms',
               'detect_p95_ms',
               'user_ok_pct',
               'user_mean_ms',
               'user_p95_ms',
               'user_jitter_ms',
               'user_throughput',
               'stale_reads',
               'stale_pct',
               'cache_hit_pct',
               'cpu_mean_pct',
               'cpu_max_pct',
               'core_cpu_pct',
               'rss_max_mb',
               'bw_used_kbps',
               'coord_msgs_per_s',
               'job_ok_pct',
               'job_refused_pct',
               'archive_ok_pct',
               'archive_write_ms',
               'archive_readable_pct',
               'lost_chunks',
               'rereplicated',
               'episodes'))}


def judge(S, add):
    """Hypotheses H12.3 to H12.9."""
    P = S.get("pipeline")
    if P:
        d = lambda fld, sysname, cfg="default": val(P, fld + "_mean", system=sysname, config=cfg)
        bb, pb = d("bw_used_kbps", "baseline"), d("bw_used_kbps", "proposed")
        add("H12.3", None if None in (bb, pb) else pb < bb, f"bandwidth used at the default point: baseline {f(bb, 0)} kbit/s, proposed {f(pb, 0)} kbit/s")
        bl, pl = d("coverage_pct", "baseline", "loss0.15"), d("coverage_pct", "proposed", "loss0.15")
        add("H12.4", None if None in (bl, pl) else (pl >= 95 and bl < pl), f"coverage at 15% loss: baseline {f(bl)}%, proposed {f(pl)}%")
        br, pr = d("user_mean_ms", "baseline"), d("user_mean_ms", "proposed")
        st = sum(float(r["stale_reads_mean"] or 0) * r["n"] for r in P if r["system"] == "proposed")
        add("H12.5", None if None in (br, pr) else (pr < br and st == 0), f"user read latency: baseline {f(br, 2)} ms, proposed {f(pr, 2)} ms; stale reads (proposed, all cells): {st:.0f}")
        ba, pa = d("archive_readable_pct", "baseline", "crash1"), d("archive_readable_pct", "proposed", "crash1")
        add("H12.6", None if None in (ba, pa) else (pa == 100 and ba < 100), f"archive readable after a manager crash: baseline {f(ba)}%, proposed {f(pa)}%")
        bc4, bc16 = d("core_cpu_pct", "baseline", "sites4"), d("core_cpu_pct", "baseline", "sites16")
        pc4, pc16 = d("core_cpu_pct", "proposed", "sites4"), d("core_cpu_pct", "proposed", "sites16")
        add("H12.7", None if None in (bc4, bc16, pc4, pc16) else ((bc16 - bc4) > (pc16 - pc4)),
            f"core CPU, 4 -> 16 sites: baseline {f(bc4, 1)} -> {f(bc16, 1)}%, proposed {f(pc4, 1)} -> {f(pc16, 1)}%")
        rr = [d("job_refused_pct", "baseline", c) for c in ("cpu25", "cpu50", "default")]
        add("H12.8", None if None in rr else rr[0] >= rr[1] >= rr[2] and rr[0] > rr[2], f"jobs refused (baseline) at CPU capacity 25 / 50 / 100: {[None if x is None else round(x, 1) for x in rr]}%")
        v = [d("archive_write_ms", "proposed", c) for c in ("vol4", "default", "vol512")]
        add("H12.9", None if None in v else v[0] < v[1] < v[2], f"archive write latency (proposed) at 4 / 64 / 512 KB: {[None if x is None else round(x, 1) for x in v]} ms")


if __name__ == "__main__":
    from experiments.week12_capstone import cli
    cli(PARTS)
