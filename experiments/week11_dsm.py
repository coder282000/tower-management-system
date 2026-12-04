"""Milestone 11, part B: distributed shared state (coherence protocols, leases, hot variable).

Owner: Bathshua Miheso
Service: services/dsm.py (home node, caching, nocache / invalidate / update / ttl protocols, leases).

Run:
    python3 -m experiments.week11_dsm --quick          python3 -m experiments.week11_dsm --part protocols,failure
    (the narrated demo: python3 -m experiments.week11_rpc_dsm --demo)

You should be able to explain:
  - Home node, version numbers and caches: why a cache hit costs 0 messages
  - write-invalidate, write-update and TTL: which are strong, which can return stale data (H11.4, H11.5)
  - write cost grows with the number of sharers (H11.6)
  - leases: a crashed or hung sharer stalls a write for at most one lease, never for ever (H11.7)
  - one hot variable is limited by its home (H11.8)

Part of the Milestone 11/12 code split. The shared helpers live in experiments/_m11.py and the orchestration (run, summary, demo)
in experiments/week11_rpc_dsm.py (team leader).
"""
import asyncio
import statistics
import time
from experiments._lab import (ms, pct)
from experiments._m11 import (PROTOCOLS, check_consistency, control_clients, dsm_setup, f, g, name_with_home, val, wait_alive)

PARTS = ("protocols", "sharers", "failure", "renewal", "hotspot")


# ============================================================================ B. distributed shared state
async def part_protocols(lab, trials, duration=4.0, rate=40):
    rows = []
    rc = control_clients(lab)
    names = [f"var{i}" for i in range(8)]
    ops = int(rate * duration)
    for trial in range(trials):
        for ratio in (0.95, 0.8, 0.5):
            for proto in PROTOCOLS:
                await dsm_setup(lab, rc, proto)
                t0 = time.time() + 0.6
                res = await asyncio.gather(*(rc[n].call("dsm.bench", names=names, ops=ops, rate=rate, read_ratio=ratio,
                                                         seed=1000 * trial + i, t0=t0, tag=n) for i, n in enumerate(lab.names)))
                recs, ctr = [], {}
                for r in res:
                    b = r["result"]
                    recs += [x + [b["node"]] for x in b["recs"]]
                    for k, v in b["counters"].items():
                        ctr[k] = ctr.get(k, 0) + v
                reads = [x for x in recs if x[0] == "r" and x[5]]
                writes = [x for x in recs if x[0] == "w" and x[5]]
                rl = [x[3] - x[2] for x in reads]
                wl = [x[3] - x[2] for x in writes]
                chk = check_consistency(recs)
                span = max(x[3] for x in recs) - min(x[2] for x in recs)
                rows.append({"trial": trial, "read_ratio": ratio, "protocol": proto, "ops": len(recs), "failed_ops": sum(1 for x in recs if not x[5]),
                             "read_mean_ms": ms(statistics.mean(rl)) if rl else None, "read_p95_ms": ms(pct(rl, 0.95)),
                             "write_mean_ms": ms(statistics.mean(wl)) if wl else None, "write_p95_ms": ms(pct(wl, 0.95)),
                             "hit_rate_pct": round(100 * ctr["hit"] / max(1, ctr["read"]), 1),
                             "msgs_per_op": round(ctr["sent"] / len(recs), 3),
                             "inv_upd_per_write": round((ctr["inv_sent"] + ctr["upd_sent"]) / max(1, len(writes)), 3),
                             "throughput_ops_s": round(len(recs) / span, 1), "stale_reads": chk["stale_reads"],
                             "stale_rate_pct": round(100 * chk["stale_reads"] / max(1, chk["reads"]), 2),
                             "max_stale_ms": chk["max_stale_ms"], "mono_violations": chk["mono_violations"],
                             "dropped_installs": ctr["dropped_installs"], "lease_waits": ctr["lease_waits"]})
        print(f"  protocols trial {trial}: done", flush=True)
    return rows


async def part_sharers(lab, trials, reps=12):
    rows = []
    rc = control_clients(lab)
    name = name_with_home(lab, "mgr1")
    writer, candidates = "cloud", ["core", "mgr2", "mgr3", "mgr4"]
    for trial in range(trials):
        for proto in ("invalidate", "update"):
            for s in range(0, 5):
                await dsm_setup(lab, rc, proto)
                r = (await rc[writer].call("dsm.share_write", name=name, readers=candidates[:s], n=reps))["result"]
                home = (await rc["mgr1"].call("dsm.stats"))["result"]
                lats = r["lats"][1:] if len(r["lats"]) > 1 else r["lats"]       # the first write finds no copies yet in some runs
                rows.append({"trial": trial, "protocol": proto, "sharers": s, "writes": reps,
                             "write_mean_ms": ms(statistics.mean(lats)), "write_p95_ms": ms(pct(lats, 0.95)),
                             "coherence_msgs_per_write": round((home["inv_sent"] + home["upd_sent"]) / reps, 3)})
        print(f"  sharers trial {trial}: done", flush=True)
    return rows


async def part_failure(lab, trials, leases=(0.5, 1.0, 2.0)):
    rows = []
    rc = control_clients(lab)
    home, writer, victim = "mgr1", "cloud", "mgr2"
    name = name_with_home(lab, home)
    for trial in range(trials):
        for lease in leases:
            for fault in ("none", "crash", "hang"):
                await lab.reset()
                await dsm_setup(lab, rc, "invalidate", lease_s=lease)
                await rc[victim].call("dsm.read", name=name)                      # the victim becomes a sharer
                await rc[writer].call("dsm.write", name=name, val="before")      # ... is invalidated ...
                await rc[victim].call("dsm.read", name=name)                      # ... and takes a fresh lease
                st0 = (await rc[home].call("dsm.stats"))["result"]
                if fault == "crash":
                    lab.kill(victim)
                elif fault == "hang":
                    lab.stop(victim)
                t = time.perf_counter()
                w = await rc[writer].call("dsm.write", name=name, val="after")
                stall = time.perf_counter() - t
                st1 = (await rc[home].call("dsm.stats"))["result"]
                if fault == "crash":
                    lab.restart(victim)
                    await wait_alive(lab, victim)
                    await rc[victim].call("dsm.config", protocol="invalidate", lease_s=lease, ttl_s=0.5)
                elif fault == "hang":
                    lab.cont(victim)
                r = await rc[victim].call("dsm.read", name=name)                  # what does the victim see once it is back?
                got = (r["result"] or {}).get("val") if r["ok"] else None
                rows.append({"trial": trial, "lease_s": lease, "fault": fault, "write_ok": int(bool(w["ok"] and (w["result"] or {}).get("ok"))),
                             "write_stall_ms": ms(stall), "stall_over_lease": round(stall / lease, 2),
                             "lease_waits": st1["lease_waits"] - st0["lease_waits"], "stale_after_return": int(got != "after")})
        print(f"  failure trial {trial}: done", flush=True)
    await lab.reset()
    return rows


async def part_renewal(lab, trials, leases=(0.5, 1.0, 2.0, 4.0), dur=4.0, rate=50):
    rows = []
    rc = control_clients(lab)
    name = name_with_home(lab, "mgr1")
    for trial in range(trials):
        for lease in leases:
            await dsm_setup(lab, rc, "invalidate", lease_s=lease)
            t0 = time.time() + 0.3
            r = (await rc["mgr2"].call("dsm.bench", names=[name], ops=int(rate * dur), rate=rate, read_ratio=1.0, seed=trial, t0=t0))["result"]
            c = r["counters"]
            rows.append({"trial": trial, "lease_s": lease, "reads": c["read"], "renewal_msgs": c["sent"],
                         "renewals_per_s": round(c["sent"] / dur, 3), "hit_rate_pct": round(100 * c["hit"] / max(1, c["read"]), 1)})
        print(f"  renewal trial {trial}: done", flush=True)
    return rows


async def part_hotspot(lab, trials, rates=(5, 10, 20, 40, 60), dur=4.0):
    """One variable, 6 nodes, 50% writes: the home serialises the writes, so this is where the design saturates."""
    rows = []
    rc = control_clients(lab)
    for trial in range(trials):
        for proto in ("nocache", "invalidate"):
            for rate in rates:
                await dsm_setup(lab, rc, proto)
                t0 = time.time() + 0.6
                res = await asyncio.gather(*(rc[n].call("dsm.bench", names=["hot"], ops=int(rate * dur), rate=rate, read_ratio=0.5,
                                                         seed=trial * 100 + i, t0=t0, tag=n) for i, n in enumerate(lab.names)))
                recs = [x for r in res for x in r["result"]["recs"]]
                ok = [x for x in recs if x[5]]
                span = max(x[3] for x in recs) - min(x[2] for x in recs)
                lat = [x[3] - x[2] for x in ok]
                rows.append({"trial": trial, "protocol": proto, "offered_ops_s": rate * len(lab.names), "ops": len(recs),
                             "failed_pct": round(100 * (len(recs) - len(ok)) / len(recs), 1), "goodput_ops_s": round(len(ok) / span, 1),
                             "mean_ms": ms(statistics.mean(lat)) if lat else None, "p95_ms": ms(pct(lat, 0.95))})
        print(f"  hotspot trial {trial}: done", flush=True)
    return rows


SPEC = {'protocols': (('read_ratio', 'protocol'),
               ('read_mean_ms',
                'read_p95_ms',
                'write_mean_ms',
                'write_p95_ms',
                'hit_rate_pct',
                'msgs_per_op',
                'inv_upd_per_write',
                'throughput_ops_s',
                'stale_reads',
                'stale_rate_pct',
                'max_stale_ms',
                'mono_violations',
                'failed_ops',
                'dropped_installs',
                'lease_waits')),
 'sharers': (('protocol', 'sharers'), ('write_mean_ms', 'write_p95_ms', 'coherence_msgs_per_write')),
 'failure': (('lease_s', 'fault'),
             ('write_stall_ms', 'stall_over_lease', 'lease_waits', 'stale_after_return', 'write_ok')),
 'renewal': (('lease_s',), ('renewals_per_s', 'hit_rate_pct')),
 'hotspot': (('protocol', 'offered_ops_s'), ('goodput_ops_s', 'failed_pct', 'mean_ms', 'p95_ms'))}


def judge(S, add):
    """Hypotheses H11.4, H11.5, H11.6, H11.7, H11.8."""
    D = S.get("protocols")
    if D:
        nr, ir = val(D, "read_mean_ms_mean", read_ratio=0.95, protocol="nocache"), val(D, "read_mean_ms_mean", read_ratio=0.95, protocol="invalidate")
        nm, im = val(D, "msgs_per_op_mean", read_ratio=0.95, protocol="nocache"), val(D, "msgs_per_op_mean", read_ratio=0.95, protocol="invalidate")
        nw, iw = val(D, "write_mean_ms_mean", read_ratio=0.5, protocol="nocache"), val(D, "write_mean_ms_mean", read_ratio=0.5, protocol="invalidate")
        ok = None if None in (nr, ir, nm, im, nw, iw) else (ir < nr and im < nm and iw > nw)
        add("H11.4", ok, f"95% reads: read latency {f(nr, 2)} (nocache) vs {f(ir, 2)} ms (invalidate), messages/op {f(nm, 2)} vs {f(im, 2)}; "
                         f"50% reads: write latency {f(nw, 2)} vs {f(iw, 2)} ms")
        strong = sum(float(r["stale_reads_mean"] or 0) * r["n"] for r in D if r["protocol"] in ("nocache", "invalidate", "update"))
        ttl_stale = sum(float(r["stale_reads_mean"] or 0) * r["n"] for r in D if r["protocol"] == "ttl")
        ttl_max = max((float(r["max_stale_ms_mean"] or 0) for r in D if r["protocol"] == "ttl"), default=0)
        add("H11.5", strong == 0 and ttl_stale > 0 and ttl_max <= 600,
            f"stale reads: nocache/invalidate/update total {strong:.0f}; ttl total {ttl_stale:.0f}, worst staleness {f(ttl_max, 0)} ms (TTL 500 ms)")

    E = S.get("sharers")
    if E:
        pts = [(r["sharers"], float(r["coherence_msgs_per_write_mean"])) for r in g(E, protocol="invalidate")]
        w0, w4 = val(E, "write_mean_ms_mean", protocol="invalidate", sharers=0), val(E, "write_mean_ms_mean", protocol="invalidate", sharers=4)
        linear = bool(pts) and all(abs(m - s) < 0.05 for s, m in pts)
        add("H11.6", linear and w0 is not None and w4 is not None and w4 > w0,
            f"invalidations per write for 0..4 sharers: {[round(m, 2) for _, m in sorted(pts)]}; write latency {f(w0, 2)} -> {f(w4, 2)} ms")

    H = S.get("hotspot")
    if H:
        top = max(r["offered_ops_s"] for r in H)
        ig, ng = val(H, "goodput_ops_s_mean", protocol="invalidate", offered_ops_s=top), val(H, "goodput_ops_s_mean", protocol="nocache", offered_ops_s=top)
        ip, np_ = val(H, "p95_ms_mean", protocol="invalidate", offered_ops_s=top), val(H, "p95_ms_mean", protocol="nocache", offered_ops_s=top)
        add("H11.8", None if None in (ig, ng) else (ig < 0.95 * top and ig <= ng),
            f"offered {top} ops/s on ONE variable: goodput invalidate {f(ig, 0)}, nocache {f(ng, 0)} ops/s; p95 latency {f(ip, 0)} vs {f(np_, 0)} ms")

    F, G = S.get("failure"), S.get("renewal")
    if F and G:
        parts, good = [], True
        for lease in sorted({r["lease_s"] for r in F}):
            for fault in ("crash", "hang"):
                s = val(F, "write_stall_ms_mean", lease_s=lease, fault=fault)
                good &= s is not None and 0.5 * lease * 1000 <= s <= lease * 1000 + 450
            parts.append(f"lease {lease}s: stall none {f(val(F, 'write_stall_ms_mean', lease_s=lease, fault='none'), 0)} / crash "
                         f"{f(val(F, 'write_stall_ms_mean', lease_s=lease, fault='crash'), 0)} / hang {f(val(F, 'write_stall_ms_mean', lease_s=lease, fault='hang'), 0)} ms")
        stale = sum(float(r["stale_after_return_mean"] or 0) * r["n"] for r in F)
        rn = [val(G, "renewals_per_s_mean", lease_s=l) for l in sorted({r["lease_s"] for r in G})]
        mono = all(a is not None and b is not None and a > b for a, b in zip(rn, rn[1:]))
        add("H11.7", good and stale == 0 and mono, "; ".join(parts) + f"; stale after return: {stale:.0f}; renewals/s for the leases: {[round(x, 2) if x is not None else None for x in rn]}")


def runners(lab, trials, quick):
    return {"protocols": lambda: part_protocols(lab, trials, 3.0 if quick else 4.0),
            "sharers": lambda: part_sharers(lab, trials, 8 if quick else 12),
            "failure": lambda: part_failure(lab, trials, (0.5, 1.0) if quick else (0.5, 1.0, 2.0)),
            "renewal": lambda: part_renewal(lab, trials, (0.5, 2.0) if quick else (0.5, 1.0, 2.0, 4.0)),
            "hotspot": lambda: part_hotspot(lab, trials, (10, 60) if quick else (5, 10, 20, 40, 60), 3.0 if quick else 4.0)}


if __name__ == "__main__":
    from experiments.week11_rpc_dsm import cli
    cli(PARTS)
