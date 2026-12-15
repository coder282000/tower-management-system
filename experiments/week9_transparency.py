"""Milestone 9: transparency and reliability, measured on the real cluster.

The application sees a LOGICAL resource ("r1/site1/status"); the system hides the physical one. Five transparencies
are implemented (services/store.py, naming.py, transparency.py) and each is tested against a NON-transparent baseline
(DirectClient: the application names the physical node and handles failures itself) on the same cluster:

  access       one interface for memory-backed, file-backed and local copies
  location     the name carries no location; a directory lookup finds the primary (cached)
  replication  one logical object, rf copies (primary-backup, sync or async), reads from the primary or from any copy
  migration    the primary copy moves to another node while clients keep working
  failure      the primary node is killed; a backup is promoted; the application only sees a slower answer

Experiments (--part), each repeated TRIALS times
  overhead      A  cost of the layer: latency and messages per operation, direct vs transparent (warm cache, cold, local)
  replication   B  write latency, read latency and balance, staleness and convergence, versus rf and sync/async
  migration     C  a client at 50 ops/s while the primary moves: errors, latency spike, lost writes
  failure       D  the primary node is killed (and relaunched): errors, client-visible outage, lost writes, recovery
  reliability   E  repeated failures: single and double node failures vs rf, measured availability vs the model
  detection     F  failure detection by the name server's monitor vs only by the clients' suspicion (crash and hang)
  fencing       G  a hung, replaced primary that resumes must not accept a stale client's write (split-brain check)

Hypotheses
  H9.1  Access/location transparency is almost free: with a warm location cache an operation costs the same one
        round trip as direct access (< 15% overhead); a cold lookup adds exactly one more round trip; a copy on the
        client's own node is reached by a function call.
  H9.2  Replication transparency costs write latency with synchronous replication (a bounded factor, since backups are
        written in parallel); asynchronous replication removes that cost but exposes stale reads; read-any balances reads.
  H9.3  Migration transparency: no error and no lost write while the primary moves; the price is a short latency spike
        (redirect + freeze); a hard-coded or static location fails for ever after the move.
  H9.4  Failure transparency: with rf >= 2 a primary crash costs the application a latency spike, not errors; the baseline
        is down until the node returns. Synchronous replication loses no acknowledged write, asynchronous may.
  H9.5  Reliability: with rf copies the object survives rf-1 simultaneous node failures; availability matches the model
        "unavailable only while every copy is down".
  H9.6  The name server's monitor shortens the outage seen by the application compared with client-side suspicion alone
        (tested for a crash, where the client gets "connection refused" at once, and for a hung node, which only a timeout reveals).
  H9.7  Fencing: a primary that hung, was replaced and then resumed cannot acknowledge a write from a client with a stale
        location cache (the backups reject its old epoch), so there is no split brain and no lost write.
Controlled: 3 managers + cloud + core (+ the client node), link 5 ms +-2 ms, seed 42, no sensor traffic.

    python3 -m experiments.week9_transparency --demo             narrated, about 2 min
    python3 -m experiments.week9_transparency --quick            1 trial of everything, about 6 min
    python3 -m experiments.week9_transparency                    3 trials, about 25 min
    options: --part overhead,replication,...   --trials N
Writes results/week9_*.csv (raw), results/week9_summary.csv (mean, sd, CI), week9_hypotheses.txt, environment.txt.
"""
import asyncio
import csv
import os
import statistics
import sys
import time

from experiments._common import acquire_lock, ci95, mean_sd, write_env
from experiments._lab import Lab, drive, ms, pct
from services.transparency import DirectClient, LogicalClient, StaticResolver, make_resolver

PARTS = ("overhead", "replication", "migration", "failure", "reliability", "detection", "fencing")


def logical(lab, scheme="nameserver", ttl=1e9, policy="primary", deadline=6.0, seed=1, table=None):
    return LogicalClient(lab.client, make_resolver(scheme, lab.client, lab.cfg, ttl=ttl, table=table),
                         read_policy=policy, deadline=deadline, seed=seed)


def msgs(lc):
    return lc.m["sent"] + lc.m["recv"] + lc.resolver.sent + lc.resolver.recv


def f(x, d=1):
    return "n/a" if x is None else f"{x:.{d}f}"


def write_csv(path, rows):
    if not rows:
        return
    os.makedirs("results", exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("saved", path)


def summarise(rows, keys, fields):
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r)
    out = []
    for k, g in groups.items():
        row = {**dict(zip(keys, k)), "n": len(g)}
        for f in fields:
            xs = [x[f] for x in g if x.get(f) not in ("", None)]
            m, sd = mean_sd(xs)
            c = ci95(xs)
            row[f + "_mean"] = "" if m is None else round(m, 3)
            row[f + "_sd"] = "" if sd is None else round(sd, 3)
            row[f + "_ci95"] = "" if c is None else round(c, 3)
        out.append(row)
    return out


# ============================================================================ A. overhead
async def part_overhead(lab, trials, n=150):
    rows = []
    for trial in range(trials):
        await lab.reset()
        await lab.admin.create(["r1/ovh/mem"], rf=1, val=0, where=["mgr1"])      # memory backend, remote
        await lab.admin.create(["r1/ovh/file"], rf=1, val=0, where=["core"])     # file backend, remote
        await lab.admin.create(["r1/ovh/local"], rf=1, val=0, where=["client"])  # a copy on the client's own node
        cases = [("direct", "mem", "mgr1"), ("direct", "file", "core"), ("warm", "mem", None), ("warm", "file", None),
                 ("cold", "mem", None), ("cold", "file", None), ("local", "local", None)]
        for case, res, where in cases:
            name = f"r1/ovh/{res}"
            if case == "direct":
                dc = DirectClient(lab.client)
                call = lambda kind, v, dc=dc, w=where, nm=name: dc.op(kind, w, nm, v)
                counters = lambda dc=dc: dc.m["sent"] + dc.m["recv"]
            else:
                lc = logical(lab, ttl=0 if case == "cold" else 1e9)
                call = lambda kind, v, lc=lc, nm=name: lc._op(kind, nm, v)
                counters = lambda lc=lc: msgs(lc)
                await call("read", None)                                           # prime the cache
            for kind in ("write", "read"):
                lat, ok_all, last = [], True, None
                m0 = counters()
                ns0 = (await lab.stats("core"))["ns_resolve"]
                for i in range(n):
                    r = await call(kind, i + 1 if kind == "write" else None)
                    lat.append(r["lat"])
                    ok_all &= r["ok"]
                    last = r
                ns1 = (await lab.stats("core"))["ns_resolve"]
                c1 = counters()
                rd = await call("read", None)                                      # uniformity: same call, same result
                uniform = bool(rd["ok"]) and (kind != "write" or rd["val"] == n)
                rows.append({"trial": trial, "case": case, "resource": res, "kind": kind, "n": n,
                             "mean_ms": ms(statistics.mean(lat)), "p50_ms": ms(pct(lat, 0.5)), "p95_ms": ms(pct(lat, 0.95)),
                             "msgs_per_op": round((c1 - m0) / n, 2),
                             "ns_resolves_per_op": round((ns1 - ns0) / n, 2), "uniform_ok": int(ok_all and uniform)})
        print(f"  overhead trial {trial}: done", flush=True)
    return rows


# ============================================================================ B. replication
async def part_replication(lab, trials, n=120):
    rows = []
    for trial in range(trials):
        for rf, mode in ((1, "sync"), (2, "sync"), (3, "sync"), (2, "async"), (3, "async")):
            await lab.reset()
            name = f"r1/rep/{rf}{mode}"
            nodes = lab.managers[:rf]
            await lab.admin.create([name], rf=rf, sync=(mode == "sync"), val=0, where=nodes)
            lp, la = logical(lab, policy="primary"), logical(lab, policy="any", seed=trial + 7)
            await lp.read(name), await la.read(name)
            before = {m: await lab.stats(m) for m in nodes}
            wl = []
            for i in range(n):
                wl.append((await lp.write(name, i + 1))["lat"])
            after = {m: await lab.stats(m) for m in nodes}
            repl_msgs = sum(after[m]["lrs_repl"] - before[m]["lrs_repl"] for m in nodes)
            repl_items = sum(after[m]["lrs_repl_items"] - before[m]["lrs_repl_items"] for m in nodes)
            await asyncio.sleep(0.3)
            rp = [(await lp.read(name))["lat"] for _ in range(n)]
            reads = [await la.read(name) for _ in range(n)]
            ra = [r["lat"] for r in reads]
            cnt = {}
            for r in reads:
                cnt[r["node"]] = cnt.get(r["node"], 0) + 1
            stale_any = stale_pri = 0
            for i in range(100):
                w = await lp.write(name, 1000 + i)
                stale_any += (await la.read(name))["v"] < w["v"]
                stale_pri += (await lp.read(name))["v"] < w["v"]
            t0, want = time.time(), (await lp.read(name))["v"]
            while time.time() - t0 < 2.0:
                st = [await lab.admin.state(m, name) for m in nodes]
                if all(s and s["v"] == want for s in st):
                    break
                await asyncio.sleep(0.005)
            rows.append({"trial": trial, "rf": rf, "mode": mode, "write_ms": ms(statistics.mean(wl)), "write_p95_ms": ms(pct(wl, 0.95)),
                         "read_primary_ms": ms(statistics.mean(rp)), "read_any_ms": ms(statistics.mean(ra)),
                         "any_max_share": round(max(cnt.values()) / n, 3), "stale_any": round(stale_any / 100, 3),
                         "stale_primary": round(stale_pri / 100, 3), "converge_ms": ms(time.time() - t0),
                         "repl_msgs_per_write": round(repl_msgs / n, 2), "repl_items_per_write": round(repl_items / n, 2)})
        print(f"  replication trial {trial}: done", flush=True)
    return rows


# ============================================================================ C. migration
async def migration_run(lab, system, rate=50, dur=8.0, t_mig=3.0):
    await lab.reset()
    name = "r1/mig/obj"
    await lab.admin.create([name], rf=2, val=0, where=["mgr1", "mgr2"])
    rec = await lab.admin.resolve(name)
    if system == "transparent":
        lc = logical(lab, deadline=1.0)
        op = lambda i, t: lc._op("write", name, i) if i % 2 == 0 else lc._op("read", name)
    elif system == "static":
        lc = logical(lab, scheme="static", deadline=1.0, table={name: rec})
        op = lambda i, t: lc._op("write", name, i) if i % 2 == 0 else lc._op("read", name)
    else:
        dc = DirectClient(lab.client)
        op = lambda i, t: dc.op("write", "mgr1", name, i) if i % 2 == 0 else dc.op("read", "mgr1", name)
    info = {}

    async def migrator():
        await asyncio.sleep(t_mig)
        info["t"] = time.time() - t0
        info["reply"] = await lab.admin.migrate(name, "mgr3")

    t0 = time.time()
    mig = asyncio.create_task(migrator())
    res = await drive(rate, dur, op, t0)
    await mig
    st = await lab.admin.state("mgr3", name)
    acked = sum(1 for r in res if r["kind"] == "write" and r["ok"])
    after = [r for r in res if r["t"] >= t_mig]
    lat = [r["lat"] for r in res if r["ok"]]
    return {"system": system, "ops": len(res), "errors": sum(1 for r in res if not r["ok"]),
            "errors_after_move": sum(1 for r in after if not r["ok"]),
            "ok_after_move_pct": round(100 * sum(1 for r in after if r["ok"]) / max(1, len(after)), 1),
            "max_ms": ms(max(lat)) if lat else None, "p99_ms": ms(pct(lat, 0.99)),
            "median_ms": ms(pct(lat, 0.5)), "redirected_ops": sum(1 for r in res if r["redirects"]),
            "retried_ops": sum(1 for r in res if r["retries"]),
            "freeze_ms": ms(info["reply"].get("freeze_s")) if info.get("reply") and info["reply"].get("ok") else None,
            "lost_writes": max(0, 1 + acked - st["v"]) if st else None}


async def part_migration(lab, trials):
    rows = []
    for trial in range(trials):
        for system in ("transparent", "static", "direct"):
            rows.append({"trial": trial, **await migration_run(lab, system)})
            r = rows[-1]
            print(f"  migration t{trial} {system:11} errors {r['errors']:3}  max {r['max_ms']} ms  redirected {r['redirected_ops']}  freeze {r['freeze_ms']} ms  lost {r['lost_writes']}", flush=True)
    return rows


# ============================================================================ D. failure
SYSTEMS = {  # name: (client kind, rf, sync, nodes, node to kill)
    "direct_mem": ("direct", 1, True, ["mgr1"], "mgr1"),
    "direct_file": ("direct", 1, True, ["cloud"], "cloud"),
    "transparent_rf1": ("logical", 1, True, ["mgr1"], "mgr1"),
    "transparent_rf2_sync": ("logical", 2, True, ["mgr1", "mgr2"], "mgr1"),
    "transparent_rf2_async": ("logical", 2, False, ["mgr1", "mgr2"], "mgr1"),
    "transparent_rf3_sync": ("logical", 3, True, ["mgr1", "mgr2", "mgr3"], "mgr1"),
}


async def failure_run(lab, system, rate=80, t_kill=3.0, t_restart=9.0, dur=15.0, fault="kill"):
    kind, rf, sync, nodes, victim = SYSTEMS[system]
    await lab.reset()
    name = f"r1/fail/{system}"
    await lab.admin.create([name], rf=rf, sync=sync, val=0, where=nodes)
    if kind == "direct":
        dc = DirectClient(lab.client)
        write = lambda i: dc.op("write", nodes[0], name, i)
        read = lambda: dc.op("read", nodes[0], name)
    else:
        lc = logical(lab, deadline=3.0)
        write = lambda i: lc._op("write", name, i)
        read = lambda: lc._op("read", name)
    op = lambda i, t: write(i) if i % 5 else read()           # 80% writes
    ev = {}

    async def chaos():
        await asyncio.sleep(t_kill)
        ev["kill"] = lab.kill(victim) if fault == "kill" else lab.stop(victim)       # kill = crash, hang = alive but silent
        await asyncio.sleep(t_restart - t_kill)
        ev["restart"] = lab.restart(victim) if fault == "kill" else lab.cont(victim)

    t0 = time.time()
    ch = asyncio.create_task(chaos())
    res = await drive(rate, dur, op, t0)
    await ch
    await asyncio.sleep(2.5)                                  # let the rejoin finish
    ok = [r for r in res if r["ok"]]
    after = [r for r in ok if r["t"] >= t_kill]
    done = sorted(r["t"] + r["lat"] for r in ok)                      # the outage is the longest gap between COMPLETED operations
    pre = [c for c in done if c < t_kill][-1:]
    post = [c for c in done if c >= t_kill]
    gaps = [b - a for a, b in zip(pre + post, post)] if post else []
    lost = lost_writes(res)
    prom = [e["ts"] - ev["kill"] for e in lab.events("core", {"ns_promoted"}) if e["ts"] >= ev["kill"]]
    rej = [e["ts"] - ev["restart"] for e in lab.events("core", {"ns_rejoined"}) if e["ts"] >= ev["restart"]]
    rec = await lab.admin.resolve(name)
    copies, consistent = None, None
    if rec:
        sts = [await lab.admin.state(nd, name) for nd in [rec["primary"]] + rec["backups"]]
        copies = len(sts)
        consistent = int(all(s and s["v"] == sts[0]["v"] and s["val"] == sts[0]["val"] for s in sts))
    return {"system": system, "ops": len(res), "errors": len(res) - len(ok), "ok_pct": round(100 * len(ok) / len(res), 2),
            "max_ms": ms(max(r["lat"] for r in ok)) if ok else None, "p99_ms": ms(pct([r["lat"] for r in ok], 0.99)),
            "client_gap_s": round(max(gaps), 3) if gaps else None, "lost_writes": lost,
            "promotion_s": round(min(prom), 3) if prom else None, "rejoin_s": round(min(rej), 3) if rej else None,
            "copies_after": copies, "consistent_after": consistent}


async def part_failure(lab, trials, systems=tuple(SYSTEMS)):
    rows = []
    for trial in range(trials):
        for system in systems:
            rows.append({"trial": trial, **await failure_run(lab, system)})
            r = rows[-1]
            print(f"  failure t{trial} {system:22} errors {r['errors']:4}  max {r['max_ms']} ms  gap {r['client_gap_s']} s  lost {r['lost_writes']}  promoted after {r['promotion_s']} s", flush=True)
    return rows


# ============================================================================ E. reliability
def all_down_intervals(per_node, nodes, t_end):
    """Intervals in [0, t_end] when EVERY node of `nodes` is down: the object has no copy left."""
    pts = sorted({0.0, t_end} | {x for n in nodes for iv in per_node.get(n, []) for x in iv if 0 <= x <= t_end})
    out = []
    for a, b in zip(pts, pts[1:]):
        mid = (a + b) / 2
        if all(any(s <= mid < e for s, e in per_node.get(n, [])) for n in nodes):
            if out and abs(out[-1][1] - a) < 1e-9:
                out[-1] = (out[-1][0], b)
            else:
                out.append((a, b))
    return out


def lost_writes(res):
    """Acknowledged writes lost: a later acknowledgement carries an OLDER version (the state went back in time)."""
    w = sorted((r["t"] + r["lat"], r["v"]) for r in res if r["ok"] and r["kind"] == "write" and r["v"])
    top = lost = 0
    for _, v in w:
        if v < top - 5:                                       # (a margin of 5 absorbs acknowledgements that arrive out of order)
            lost += top - v + 1
            top = v
        else:
            top = max(top, v)
    return lost


async def reliability_run(lab, scenario, rate=20):
    await lab.reset()
    objs = {"direct": ("direct", ["mgr1"]), "rf1": ("logical", ["mgr1"]), "rf2": ("logical", ["mgr1", "mgr2"]),
            "rf3": ("logical", ["mgr1", "mgr2", "mgr3"])}
    sched = {"single": [("mgr1", 3, 6), ("mgr2", 11, 14), ("mgr1", 18, 21)], "double": [("mgr1", 4, 10), ("mgr2", 5, 10)]}[scenario]
    dur = {"single": 24.0, "double": 16.0}[scenario]
    clients = {}
    for k, (kind, nodes) in objs.items():
        await lab.admin.create([f"r1/rel/{k}"], rf=len(nodes), val=0, where=nodes)
        clients[k] = DirectClient(lab.client) if kind == "direct" else logical(lab, deadline=1.0, seed=3)
    intervals, t0 = {}, time.time()

    async def fail(node, ts, te):
        await asyncio.sleep(max(0, t0 + ts - time.time()))
        tk = time.time() - t0
        lab.kill(node)
        await asyncio.sleep(max(0, t0 + te - time.time()))
        lab.restart(node)
        while not await lab.stats(node, timeout=0.3):
            await asyncio.sleep(0.1)
        intervals.setdefault(node, []).append((tk, time.time() - t0))

    async def load(k):
        c, name = clients[k], f"r1/rel/{k}"
        if k == "direct":
            return await drive(rate, dur, lambda i, t: c.op("write", "mgr1", name, i) if i % 2 else c.op("read", "mgr1", name), t0)
        return await drive(rate, dur, lambda i, t: c._op("write", name, i) if i % 2 else c._op("read", name), t0)

    fails = [asyncio.create_task(fail(*f)) for f in sched]
    results = dict(zip(objs, await asyncio.gather(*[load(k) for k in objs])))
    await asyncio.gather(*fails)
    await asyncio.sleep(2.5)
    out = []
    for k, (kind, nodes) in objs.items():
        res = results[k]
        okr = [r for r in res if r["ok"]]
        window = 0.0 if kind == "direct" else 1.0                  # a logical client retries for 1 s: shorter outages are masked
        down = sum(max(0.0, b - a - window) for a, b in all_down_intervals(intervals, nodes, dur))
        lost = lost_writes(res)
        out.append({"scenario": scenario, "object": k, "ops": len(res), "errors": len(res) - len(okr),
                    "availability": round(len(okr) / len(res), 4), "predicted": round(1 - down / dur, 4),
                    "max_ms": ms(max(r["lat"] for r in okr)) if okr else None, "lost_writes": lost, "data_lost": int(lost > 0)})
    return out


async def part_reliability(lab, trials):
    rows = []
    for trial in range(trials):
        for scenario in ("single", "double"):
            for r in await reliability_run(lab, scenario):
                rows.append({"trial": trial, **r})
                print(f"  reliability t{trial} {scenario:6} {r['object']:6} availability {r['availability']}  predicted {r['predicted']}  errors {r['errors']}  data_lost {r['data_lost']}", flush=True)
    return rows


# ============================================================================ F. detection  /  G. fencing
async def fencing_run(lab):
    """A primary that was hung, replaced, and then resumed must not accept a write from a client with a stale cache."""
    await lab.reset()
    name = "r1/fence/obj"
    await lab.admin.create([name], rf=2, val=0, where=["mgr1", "mgr2"])
    stale, fresh = logical(lab, deadline=3.0), logical(lab, deadline=6.0, seed=5)
    await stale.write(name, 1)                                    # the stale client caches primary=mgr1, epoch 1
    lab.stop("mgr1")                                              # the primary hangs
    w2 = await fresh.write(name, 2)                               # another client forces the failover to mgr2 (epoch 2)
    lab.cont("mgr1")                                              # the old primary wakes up, still believing it is primary
    w3 = await stale.write(name, 3)                               # the stale client writes to the old location first
    rec = await lab.admin.resolve(name)                           # the AUTHORITATIVE copy is the primary the name server names
    st = await lab.admin.state(rec["primary"], name)
    return {"zombie_acked": int(w3["ok"] and w3["node"] == "mgr1"), "write_survived": int(bool(st and st["val"] == 3)),
            "redirects": w3["redirects"], "served_by": w3["node"], "attempts": w3["attempts"]}


async def part_detection(trials):
    rows = []
    for monitor in (0.5, 0):
        async with Lab("m9det", lrs={"monitor_s": monitor, "rf": 2}, base_port=32000) as lab:
            for fault in ("kill", "hang"):
                for trial in range(trials):
                    r = await failure_run(lab, "transparent_rf2_sync", fault=fault)
                    rows.append({"trial": trial, "monitor_s": monitor, "fault": fault, **{k: r[k] for k in ("errors", "max_ms", "p99_ms", "client_gap_s", "promotion_s", "lost_writes")}})
                    print(f"  detection t{trial} monitor={monitor} {fault}: max {r['max_ms']} ms  gap {r['client_gap_s']} s  promoted after {r['promotion_s']} s  errors {r['errors']}", flush=True)
    return rows


async def part_fencing(trials):
    rows = []
    async with Lab("m9fence", lrs={"monitor_s": 0, "rf": 2}, base_port=32500) as lab:
        for trial in range(trials):
            r = await fencing_run(lab)
            rows.append({"trial": trial, **r})
            print(f"  fencing t{trial}: zombie acknowledged the stale write: {r['zombie_acked']}, write survived: {r['write_survived']}, served by {r['served_by']} after {r['redirects']} redirect(s)", flush=True)
    return rows


# ============================================================================ verdicts
def gm(rows, k, **flt):
    xs = [r[k] for r in rows if all(r.get(a) == b for a, b in flt.items()) and r.get(k) not in ("", None)]
    return statistics.mean(xs) if xs else None


def verdicts(R):
    L = []
    ok = lambda b: "SUPPORTED" if b else "NOT SUPPORTED"
    o = R.get("overhead")
    if o:
        lines = []
        for res in ("mem", "file"):
            d = gm(o, "mean_ms", case="direct", resource=res, kind="read")
            w = gm(o, "mean_ms", case="warm", resource=res, kind="read")
            c = gm(o, "mean_ms", case="cold", resource=res, kind="read")
            cm, wm = gm(o, "msgs_per_op", case="cold", resource=res, kind="read"), gm(o, "msgs_per_op", case="warm", resource=res, kind="read")
            lines.append((res, d, w, c, wm, cm))
        loc = gm(o, "mean_ms", case="local", kind="read")
        uni = all(r["uniform_ok"] for r in o)
        good = all(w / d - 1 < 0.15 and abs((cm - wm) - 2) < 0.4 for _, d, w, c, wm, cm in lines) and loc is not None and loc < 1.0 and uni
        L.append("H9.1 read latency direct/warm/cold (ms): " + "; ".join(f"{res} {d:.1f}/{w:.1f}/{c:.1f} (msgs {wm:.1f}->{cm:.1f})" for res, d, w, c, wm, cm in lines) +
                 f"; local copy {loc:.2f} ms; identical results everywhere: {uni}: {ok(good)}")
    r = R.get("replication")
    if r:
        w1, w3s, w3a = gm(r, "write_ms", rf=1, mode="sync"), gm(r, "write_ms", rf=3, mode="sync"), gm(r, "write_ms", rf=3, mode="async")
        s_sync, s_async = gm(r, "stale_any", rf=3, mode="sync"), gm(r, "stale_any", rf=3, mode="async")
        share = gm(r, "any_max_share", rf=3, mode="sync")
        L.append(f"H9.2 write ms rf1 {w1:.1f}, rf3 sync {w3s:.1f} (x{w3s / w1:.2f}), rf3 async {w3a:.1f} (x{w3a / w1:.2f}); stale reads from any copy: sync {s_sync:.2f}, "
                 f"async {s_async:.2f}; busiest copy serves {share:.2f} of read-any (ideal 0.33): {ok(w3s / w1 < 4 and w3a / w1 < 1.4 and s_sync == 0 and s_async > 0 and share < 0.5)}")
    m = R.get("migration")
    if m:
        te, tm, tl = gm(m, "errors", system="transparent"), gm(m, "max_ms", system="transparent"), gm(m, "lost_writes", system="transparent")
        se, de = gm(m, "errors_after_move", system="static"), gm(m, "errors_after_move", system="direct")
        L.append(f"H9.3 transparent: errors {f(te)}, max latency {f(tm, 0)} ms, lost writes {f(tl)}, freeze {f(gm(m, 'freeze_ms', system='transparent'))} ms; "
                 f"errors after the move: static map {f(se, 0)}, hard-coded node {f(de, 0)}: {ok(te == 0 and tl == 0 and tm < 300 and se > 0 and de > 0)}")
    if R.get("failure"):
        t2, d1 = "transparent_rf2_sync", "direct_mem"
        sync_lost, async_lost = gm(R["failure"], "lost_writes", system="transparent_rf2_sync"), gm(R["failure"], "lost_writes", system="transparent_rf2_async")
        fr = R["failure"]
        L.append(f"H9.4 primary killed: errors direct {f(gm(fr, 'errors', system=d1), 0)}, rf2 sync {f(gm(fr, 'errors', system=t2))}; client-visible gap direct {f(gm(fr, 'client_gap_s', system=d1), 2)} s "
                 f"vs rf2 {f(gm(fr, 'client_gap_s', system=t2), 2)} s; worst latency rf2 {f(gm(fr, 'max_ms', system=t2), 0)} ms; acknowledged writes lost: sync {f(sync_lost)}, async {f(async_lost)}, "
                 f"direct_mem {f(gm(fr, 'lost_writes', system=d1))}: {ok((gm(fr, 'errors', system=t2) or 0) <= 2 and (gm(fr, 'client_gap_s', system=t2) or 9) < 1.5 and (sync_lost or 0) == 0)}")
    e = R.get("reliability")
    if e:
        parts = []
        good = True
        for sc in ("single", "double"):
            for ob in ("direct", "rf1", "rf2", "rf3"):
                a, p = gm(e, "availability", scenario=sc, object=ob), gm(e, "predicted", scenario=sc, object=ob)
                parts.append(f"{sc}/{ob} {a:.3f} (model {p:.3f})")
                good &= abs(a - p) < 0.1
        lost = {ob: gm(e, "data_lost", scenario="double", object=ob) for ob in ("rf1", "rf2", "rf3")}
        L.append("H9.5 availability measured (model = unavailable only while every copy is down, minus the client's 1 s retry window): " + "; ".join(parts) + f"; data lost in the double failure: {lost}: {ok(good and lost['rf3'] == 0)}")
    d = R.get("detection")
    if d:
        g = lambda mon, fl, k="client_gap_s": gm(d, k, monitor_s=mon, fault=fl)
        L.append(f"H9.6 outage seen by the application (s) / worst operation (ms): kill with monitor {f(g(0.5, 'kill'), 2)}/{f(g(0.5, 'kill', 'max_ms'), 0)}, kill suspicion only {f(g(0, 'kill'), 2)}/{f(g(0, 'kill', 'max_ms'), 0)}; "
                 f"hang with monitor {f(g(0.5, 'hang'), 2)}/{f(g(0.5, 'hang', 'max_ms'), 0)}, hang suspicion only {f(g(0, 'hang'), 2)}/{f(g(0, 'hang', 'max_ms'), 0)}: "
                 f"{ok(None not in (g(0.5, 'hang'), g(0, 'hang')) and g(0.5, 'hang') < g(0, 'hang') * 0.9)}")
    fe = R.get("fencing")
    if fe:
        za, ws = sum(r["zombie_acked"] for r in fe), sum(r["write_survived"] for r in fe)
        L.append(f"H9.7 a resumed, replaced primary acknowledged {za} of {len(fe)} writes from a stale client; the write survived on the new primary in {ws} of {len(fe)}: {ok(za == 0 and ws == len(fe))}")
    return L


# ============================================================================ demo
async def demo():
    print("Milestone 9 demo: the application only ever says read/write(name).\n")
    async with Lab("m9demo", lrs={"rf": 2}, base_port=33000) as lab:
        await lab.reset()
        names = ["r1/site1/status", "r1/site2/status", "r2/site3/status"]
        await lab.admin.create(names[:2], rf=2, val={"grid": "ok"})
        await lab.admin.create(["r1/site9/local"], rf=1, val={"grid": "ok"}, where=["client"])
        lc = logical(lab)
        print("ACCESS + LOCATION   same call for a remote memory copy, a remote file copy and a copy on this very node:")
        for nm in names[:2] + ["r1/site9/local"]:
            r = await lc.write(nm, {"grid": "down"})
            rec = await lab.admin.resolve(nm)
            print(f"   write({nm!r}) ok={r['ok']} v={r['v']} lat={r['lat'] * 1000:.1f} ms   (physical: primary {rec['primary']}, backups {rec['backups']} - the application never saw this)")
        print("\nREPLICATION         the same object read from every copy, versions identical:")
        rec = await lab.admin.resolve(names[0])
        for nd in [rec["primary"]] + rec["backups"]:
            print("  ", nd, await lab.admin.state(nd, names[0]))
        print("\nMIGRATION           a client writes 50 ops/s while the primary moves to another node:")
        r = await migration_run(lab, "transparent")
        print(f"   errors {r['errors']} of {r['ops']}, ops redirected {r['redirected_ops']}, writes frozen for {r['freeze_ms']} ms, slowest op {r['max_ms']} ms, lost writes {r['lost_writes']}")
        r2 = await migration_run(lab, "direct")
        print(f"   baseline (hard-coded node): errors {r2['errors']} of {r2['ops']}, {r2['ok_after_move_pct']}% of the calls after the move succeed")
        print("\nFAILURE             the node holding the primary is killed (SIGKILL) while the client keeps working:")
        for system in ("transparent_rf2_sync", "direct_mem"):
            r = await failure_run(lab, system, dur=12.0, t_restart=8.0)
            print(f"   {system:21} errors {r['errors']:4} of {r['ops']}, outage seen by the application {r['client_gap_s']} s, slowest op {r['max_ms']} ms, "
                  f"backup promoted after {r['promotion_s'] if r['promotion_s'] is not None else 'n/a (no backup)'} s, acknowledged writes lost {r['lost_writes']}, copies after recovery {r['copies_after']} consistent={r['consistent_after']}")
    print("\nFailure -> Detection -> Recovery -> Service Restoration: the transparent client saw a latency spike; the baseline was down until the node came back.")


# ============================================================================ main
async def main():
    acquire_lock()
    if "--demo" in sys.argv:
        return await demo()
    quick = "--quick" in sys.argv
    trials = int(sys.argv[sys.argv.index("--trials") + 1]) if "--trials" in sys.argv else (1 if quick else 3)
    parts = sys.argv[sys.argv.index("--part") + 1].split(",") if "--part" in sys.argv else list(PARTS)
    write_env({"experiment": "week9", "trials": trials, "parts": parts, "managers": 3, "storage": "mgr1,mgr2,mgr3,cloud,core(+client)",
               "monitor_s": 0.5, "async_flush_s": 0.05})
    R = {}
    main_parts = [p for p in parts if p not in ("detection", "fencing")]
    if main_parts:
        async with Lab("m9", lrs={"rf": 2}, base_port=30000) as lab:
            for p in main_parts:
                print(f"\n== {p}", flush=True)
                R[p] = await {"overhead": part_overhead, "replication": part_replication, "migration": part_migration,
                              "failure": part_failure, "reliability": part_reliability}[p](lab, trials)
                write_csv(f"results/week9_{p}.csv", R[p])
    if "detection" in parts:
        print("\n== detection", flush=True)
        R["detection"] = await part_detection(trials)
        write_csv("results/week9_detection.csv", R["detection"])
    if "fencing" in parts:
        print("\n== fencing", flush=True)
        R["fencing"] = await part_fencing(trials)
        write_csv("results/week9_fencing.csv", R["fencing"])
    # summary: mean, sd, 95% CI of every numeric column
    summ = []
    keys = {"overhead": ["case", "resource", "kind"], "replication": ["rf", "mode"], "migration": ["system"], "failure": ["system"],
            "reliability": ["scenario", "object"], "detection": ["monitor_s", "fault"], "fencing": []}
    for p, rows in R.items():
        fields = [k for k in rows[0] if k not in keys[p] + ["trial", "n"] and isinstance(rows[0][k], (int, float))]
        for s in summarise(rows, keys[p], fields):
            summ.append({"part": p, **s})
    allkeys = sorted({k for s in summ for k in s}, key=lambda k: (k != "part", k))
    write_csv("results/week9_summary.csv", [{k: s.get(k, "") for k in allkeys} for s in summ])
    L = verdicts(R)
    print("\nHypothesis check (means over trials; sd and 95% CI in results/week9_summary.csv)")
    for line in L:
        print("  " + line)
    with open("results/week9_hypotheses.txt", "w") as f:
        f.write("\n".join(L) + "\n")
    print("saved results/week9_hypotheses.txt")


if __name__ == "__main__":
    asyncio.run(main())
