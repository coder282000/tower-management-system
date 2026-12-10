"""Milestone 11, part A: Remote Procedure Calls (client stub, server stub, call semantics, batching, REST).

Owner: Bernadette Weloba
Services: services/rpc.py (stubs, three call semantics, batching client) and services/rest.py (REST gateway).

Run:
    python3 -m experiments.week11_rpc --quick          python3 -m experiments.week11_rpc --part rpc,semantics
    (the narrated demo: python3 -m experiments.week11_rpc_dsm --demo)

You should be able to explain:
  - Client -> client stub -> network -> server stub -> procedure, and what marshalling costs
  - maybe / at-least-once / at-most-once: what each does to a non-idempotent counter under message loss (H11.2)
  - why batching cuts messages per call and raises the throughput ceiling, but adds latency at low load (H11.3)
  - RPC against a raw message and against REST: latency and bytes (H11.1a, H11.1b, H11.1c)
  - gRPC is compared by reasoning, not measured (state it)

Part of the Milestone 11/12 code split. The shared helpers live in experiments/_m11.py and the orchestration (run, summary, demo)
in experiments/week11_rpc_dsm.py (team leader).
"""
import asyncio
import random
import statistics
import time
import psutil
from comms.message import Message
from experiments._lab import (drive, ms, pct)
from services.rest import rest_request
from services.rpc import BatchingClient, RpcClient
from experiments._m11 import (REST_PORT, f, val)

PARTS = ("rpc", "semantics", "batching")


# ============================================================================ A. rpc, semantics, batching
def marshal_rows(trials, reps=300):
    rows = []
    for trial in range(trials):
        for size in (16, 1024, 16384, 262144):
            m = Message("a", "b", "RPC_CALL", {"cid": "c.1", "proc": "echo", "args": {"data": "x" * size}, "sem": "amo"})
            t = time.perf_counter()
            for _ in range(reps):
                Message.decode(m.encode())
            us = 1e6 * (time.perf_counter() - t) / reps
            rows.append({"trial": trial, "payload_bytes": size, "wire_bytes": len(m.encode()), "marshal_us": round(us, 2)})
    return rows


async def part_rpc(lab, trials, n=120):
    rows = []
    cl, link = lab.client, lab.client.link
    for trial in range(trials):
        for size in (16, 1024, 16384):
            data = "x" * size
            rc = RpcClient(cl, "core", sem="amo", timeout=2.0)
            cases = {}

            async def local():
                t = time.perf_counter()
                cl.rpc.procs["echo"](data=data)
                return {"lat": time.perf_counter() - t, "out": 0, "in": 0, "ok": True}

            async def raw():
                m = cl.msg("core", "ECHO", {"data": data})
                t = time.perf_counter()
                r = await cl.send("core", m, wait_reply=True, timeout=2.0)
                return {"lat": time.perf_counter() - t, "out": len(m.encode()), "in": len(r.encode()) if r else 0, "ok": r is not None}

            async def rpc():
                r = await rc.call("echo", data=data)
                return {"lat": r["lat"], "out": r["bytes_out"], "in": r["bytes_in"], "ok": r["ok"]}

            async def rest():
                r = await rest_request(REST_PORT, "POST", "/echo", {"data": data}, link=link)
                return {"lat": r["lat"], "out": r["bytes_out"], "in": r["bytes_in"], "ok": r is not None and r["status"] == 200} if r else \
                    {"lat": 0, "out": 0, "in": 0, "ok": False}

            for name, fn in (("local", local), ("raw", raw), ("rpc", rpc), ("rest", rest)):
                await fn()                                                  # warm up
                res = [await fn() for _ in range(n)]
                lat = [x["lat"] for x in res]
                out_b, in_b = statistics.mean(x["out"] for x in res), statistics.mean(x["in"] for x in res)
                rows.append({"trial": trial, "path": name, "payload_bytes": size, "n": n, "ok_pct": round(100 * sum(x["ok"] for x in res) / n, 1),
                             "mean_ms": ms(statistics.mean(lat)), "p50_ms": ms(pct(lat, 0.5)), "p95_ms": ms(pct(lat, 0.95)),
                             "bytes_out": round(out_b), "bytes_in": round(in_b),
                             "overhead_bytes": round(out_b + in_b - 2 * size) if name != "local" else 0})
        print(f"  rpc trial {trial}: done", flush=True)
    return rows


async def part_semantics(lab, trials, N=100):
    rows = []
    cl = lab.client
    ctl = RpcClient(cl, "core", sem="amo", timeout=3.0)

    async def set_reply_loss(p):
        await cl.send("core", cl.msg("core", "RPC_CONFIG", {"reply_loss": p}), wait_reply=True, emulate=False)

    for trial in range(trials):
        for loss in (0.0, 0.1, 0.2):
            for sem in ("maybe", "alo", "amo"):
                key = f"k-{trial}-{sem}-{loss}"
                st0 = (await ctl.call("rpc_stats"))["result"]
                await set_reply_loss(loss)
                cl.link.rng = random.Random(100 * trial + int(loss * 100))   # the same loss pattern for every semantics
                cl.link.loss = loss                                          # requests are lost too
                c = RpcClient(cl, "core", sem=sem, timeout=0.15, retries=6)
                res = [await c.call("incr", key=key) for _ in range(N)]
                cl.link.loss = 0.0
                await set_reply_loss(0.0)
                st1 = (await ctl.call("rpc_stats"))["result"]
                final = (await ctl.call("get_counter", key=key))["result"]
                acked = sum(1 for r in res if r["ok"])
                lat = [r["lat"] for r in res]
                rows.append({"trial": trial, "loss": loss, "semantics": sem, "issued": N, "acked": acked, "failed_calls": N - acked,
                             "executed_on_server": final, "error": final - N, "double_counted": max(0, final - N),
                             "lost_updates": max(0, N - final), "unknown_to_client": final - acked,
                             "attempts_per_call": round(c.m["attempts"] / N, 3),
                             "dup_suppressed": st1["dup_suppressed"] - st0["dup_suppressed"],
                             "replies_dropped": st1["replies_dropped"] - st0["replies_dropped"],
                             "mean_ms": ms(statistics.mean(lat)), "p95_ms": ms(pct(lat, 0.95))})
        print(f"  semantics trial {trial}: done", flush=True)
    return rows


async def part_batching(lab, trials, rates=(100, 400, 800, 1200), dur=2.0):
    rows = []
    cl = lab.client
    core_pid = lab.procs[lab.names.index("core")].pid
    modes = (("percall", None), ("batch_5ms", (0.005, 32)), ("batch_20ms", (0.02, 64)))
    for trial in range(trials):
        for rate in rates:
            for mode, cfg in modes:
                c = RpcClient(cl, "core", sem="amo", timeout=5.0)
                bc = BatchingClient(c, *cfg) if cfg else None

                async def op(i, t):
                    return await (bc.call("echo", data="ping") if bc else c.call("echo", data="ping"))

                p0, c0 = psutil.Process(core_pid).cpu_times(), time.process_time()
                t0 = time.time() + 0.2
                res = await drive(rate, dur, op, t0=t0)
                p1, c1 = psutil.Process(core_pid).cpu_times(), time.process_time()
                n = len(res)
                ok = [r for r in res if r["ok"]]
                span = max(r["t"] + r["lat"] for r in res) - min(r["t"] for r in res)
                lat = [r["lat"] for r in ok]
                rows.append({"trial": trial, "offered_per_s": rate, "mode": mode, "calls": n, "ok_pct": round(100 * len(ok) / n, 1),
                             "throughput_per_s": round(len(ok) / span, 1), "mean_ms": ms(statistics.mean(lat)) if lat else None,
                             "p95_ms": ms(pct(lat, 0.95)), "msgs_per_call": round(c.m["msgs_out"] / n, 3),
                             "bytes_per_call": round((c.m["bytes_out"] + c.m["bytes_in"]) / n),
                             "server_cpu_ms_per_call": round(1000 * ((p1.user + p1.system) - (p0.user + p0.system)) / n, 3),
                             "client_cpu_ms_per_call": round(1000 * (c1 - c0) / n, 3)})
                await asyncio.sleep(0.3)
        print(f"  batching trial {trial}: done", flush=True)
    return rows


SPEC = {'rpc': (('path', 'payload_bytes'), ('mean_ms', 'p95_ms', 'overhead_bytes', 'bytes_out', 'bytes_in', 'ok_pct')),
 'marshal': (('payload_bytes',), ('marshal_us', 'wire_bytes')),
 'semantics': (('loss', 'semantics'),
               ('lost_updates',
                'double_counted',
                'error',
                'failed_calls',
                'acked',
                'unknown_to_client',
                'attempts_per_call',
                'mean_ms',
                'p95_ms',
                'dup_suppressed')),
 'batching': (('offered_per_s', 'mode'),
              ('throughput_per_s',
               'mean_ms',
               'p95_ms',
               'msgs_per_call',
               'bytes_per_call',
               'server_cpu_ms_per_call',
               'client_cpu_ms_per_call',
               'ok_pct'))}


def judge(S, add):
    """Hypotheses H11.1a, H11.1b, H11.1c, H11.2, H11.3."""
    A = S.get("rpc")
    if A:
        raw, rpc = val(A, "mean_ms_mean", path="raw", payload_bytes=16), val(A, "mean_ms_mean", path="rpc", payload_bytes=16)
        rb, pb = val(A, "overhead_bytes_mean", path="rest", payload_bytes=16), val(A, "overhead_bytes_mean", path="rpc", payload_bytes=16)
        add("H11.1a", None if None in (raw, rpc) else rpc <= 1.15 * raw,
            f"16 B call: raw message {f(raw, 2)} ms, RPC {f(rpc, 2)} ms ({f(100 * (rpc / raw - 1) if raw and rpc else None)}%)")
        add("H11.1b", None if None in (rb, pb) else rb > pb,
            f"bytes beyond the payload for a 16 B echo (request + reply): RPC {f(pb, 0)}, REST {f(rb, 0)}")
        m = S.get("marshal", [])
        m1, m2 = val(m, "marshal_us_mean", payload_bytes=16384), val(m, "marshal_us_mean", payload_bytes=262144)
        ratio = m2 / m1 if m1 and m2 else None
        add("H11.1c", None if ratio is None else 8 <= ratio <= 24,
            f"marshalling (encode + decode) 16 KB {f(m1, 1)} us, 256 KB {f(m2, 1)} us: x{f(ratio)} for x16 the payload")

    B = S.get("semantics")
    if B:
        res, good = [], True
        for loss in (0.1, 0.2):
            mb = val(B, "lost_updates_mean", loss=loss, semantics="maybe")
            al = val(B, "double_counted_mean", loss=loss, semantics="alo")
            am = val(B, "error_mean", loss=loss, semantics="amo")
            amf = val(B, "failed_calls_mean", loss=loss, semantics="amo")
            res.append(f"loss {int(loss * 100)}%: maybe lost {f(mb)}, at-least-once double-counted {f(al)}, at-most-once error {f(am)} (failed calls {f(amf)})")
            good &= (mb or 0) > 0 and (al or 0) > 0 and am == 0
        add("H11.2", good, "; ".join(res))

    C = S.get("batching")
    if C:
        hi, lo = max(r["offered_per_s"] for r in C), min(r["offered_per_s"] for r in C)
        pm, bm = val(C, "msgs_per_call_mean", offered_per_s=hi, mode="percall"), val(C, "msgs_per_call_mean", offered_per_s=hi, mode="batch_20ms")
        pt, bt = val(C, "throughput_per_s_mean", offered_per_s=hi, mode="percall"), val(C, "throughput_per_s_mean", offered_per_s=hi, mode="batch_20ms")
        pl, bl = val(C, "mean_ms_mean", offered_per_s=lo, mode="percall"), val(C, "mean_ms_mean", offered_per_s=lo, mode="batch_20ms")
        ok = None if None in (pm, bm, pt, bt, pl, bl) else (bm < 0.25 * pm and bt >= 1.3 * pt and bl > pl)
        add("H11.3", ok, f"at {hi}/s offered: messages per call {f(pm, 2)} -> {f(bm, 2)}, throughput {f(pt, 0)} -> {f(bt, 0)}/s; at {lo}/s latency {f(pl, 1)} -> {f(bl, 1)} ms")


def runners(lab, trials, quick):
    return {"rpc": lambda: part_rpc(lab, trials, 40 if quick else 120),
            "semantics": lambda: part_semantics(lab, trials, 40 if quick else 100),
            "batching": lambda: part_batching(lab, trials, (100, 3200) if quick else (100, 800, 1600, 3200), 1.5 if quick else 2.0)}


def extra_raw(parts, trials):
    """The marshalling benchmark has no cluster: it belongs to the rpc part."""
    return {"marshal": marshal_rows(trials)} if "rpc" in parts else {}


if __name__ == "__main__":
    from experiments.week11_rpc_dsm import cli
    cli(PARTS)
