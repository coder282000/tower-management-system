"""Shared helpers for Milestones 11 and 12."""
import asyncio
import csv
import math
import os
import statistics
import time
import zlib

from services.rpc import RpcClient

BASE_PORT = 45000
REST_PORT = 45010
HOMES = ["mgr1", "mgr2", "mgr3", "mgr4"]
PROTOCOLS = ("nocache", "invalidate", "update", "ttl")

_NAME_CACHE = {}


def f(x, digits=2):
    if x is None:
        return "none"
    try:
        return f"{float(x):.{digits}f}"
    except (TypeError, ValueError):
        return str(x)


def val(rows, key, **filters):
    for r in rows or []:
        if all(r.get(k) == v for k, v in filters.items()):
            v = r.get(key)
            if v is None:
                return None
            try:
                return float(v)
            except (TypeError, ValueError):
                return v
    return None


def g(rows, **filters):
    return [r for r in rows or [] if all(r.get(k) == v for k, v in filters.items())]


def write_csv(path, rows):
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    if not rows:
        return
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def summarise(rows, keys, fields):
    groups = {}
    for r in rows or []:
        k = tuple(r.get(key) for key in keys)
        groups.setdefault(k, []).append(r)
    out = []
    for k, rs in groups.items():
        row = {keys[i]: k[i] for i in range(len(keys))}
        row["n"] = len(rs)
        for fld in fields:
            nums = []
            for r in rs:
                v = r.get(fld)
                if v is None:
                    continue
                try:
                    nums.append(float(v))
                except (TypeError, ValueError):
                    pass
            if not nums:
                row[f"{fld}_mean"] = None
                row[f"{fld}_sd"] = None
                row[f"{fld}_ci"] = None
                continue
            row[f"{fld}_mean"] = round(statistics.mean(nums), 4)
            if len(nums) > 1:
                sd = statistics.stdev(nums)
                row[f"{fld}_sd"] = round(sd, 4)
                t = 1.96 if len(nums) >= 30 else 2.2
                row[f"{fld}_ci"] = round(t * sd / math.sqrt(len(nums)), 4)
            else:
                row[f"{fld}_sd"] = 0.0
                row[f"{fld}_ci"] = 0.0
        out.append(row)
    return out


def make_lab(tag="m11", dsm_cfg=None):
    from experiments._lab import Lab
    cfg_extra = {"dsm": {"enabled": True, "homes": list(HOMES), **(dsm_cfg or {})}}
    return Lab(tag, managers=4, sites=0, base_port=BASE_PORT, cfg_extra=cfg_extra)


def control_clients(lab, timeout=5.0, retries=3):
    return {n: RpcClient(lab.client, n, sem="amo", timeout=timeout, retries=retries) for n in lab.names}


async def dsm_setup(lab, rc, protocol, **kwargs):
    await asyncio.gather(*(rc[n].call("dsm.config", protocol=protocol, **kwargs) for n in lab.names))


def name_with_home(lab, home_name):
    homes = lab.cfg["dsm"]["homes"]
    if home_name not in homes:
        raise ValueError(f"{home_name!r} not in dsm.homes {homes!r}")
    target = homes.index(home_name)
    key = (tuple(homes), target)
    if key in _NAME_CACHE:
        return _NAME_CACHE[key]
    for i in range(100000):
        cand = f"var{i}"
        if zlib.crc32(cand.encode()) % len(homes) == target:
            _NAME_CACHE[key] = cand
            return cand
    raise RuntimeError(f"no name maps to home {home_name}")


async def wait_alive(lab, node, timeout=15.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st = await lab.stats(node)
            if st:
                return True
        except Exception:
            pass
        await asyncio.sleep(0.2)
    raise TimeoutError(f"{node} did not answer within {timeout}s")


def check_consistency(recs):
    reads = [r for r in (recs or []) if len(r) >= 8 and r[0] == "r" and r[5]]
    writes = [r for r in (recs or []) if len(r) >= 8 and r[0] == "w" and r[5]]
    by_name_writes = {}
    for w in writes:
        by_name_writes.setdefault(w[1], []).append(w)
    for wl in by_name_writes.values():
        wl.sort(key=lambda x: x[3])
    stale_reads = 0
    max_stale_ms = 0.0
    for r in reads:
        prior = [w for w in by_name_writes.get(r[1], []) if w[3] <= r[2]]
        if not prior:
            continue
        latest = prior[-1]
        try:
            if r[4] is not None and latest[4] is not None and int(r[4]) < int(latest[4]):
                stale_reads += 1
                gap_ms = 1000.0 * max(0.0, r[2] - latest[3])
                if gap_ms > max_stale_ms:
                    max_stale_ms = gap_ms
        except (TypeError, ValueError):
            pass
    mono = 0
    by_node_name = {}
    for r in reads:
        by_node_name.setdefault((r[7], r[1]), []).append(r)
    for rl in by_node_name.values():
        rl.sort(key=lambda x: x[2])
        for i in range(1, len(rl)):
            try:
                if rl[i][4] is not None and rl[i - 1][4] is not None and int(rl[i][4]) < int(rl[i - 1][4]):
                    mono += 1
            except (TypeError, ValueError):
                pass
    return {"stale_reads": stale_reads, "reads": len(reads),
            "max_stale_ms": round(max_stale_ms, 2), "mono_violations": mono}
