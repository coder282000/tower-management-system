"""Milestone 11: Remote Procedure Calls.

        Client code -> client stub -> network -> server stub -> procedure

  The application calls   await stub.incr(key="alarms")   and never sees a message. The stub
    1. marshals the arguments (JSON, the same wire format as every other message in the system),
    2. gives the call an id (cid = client boot id + sequence number),
    3. sends it, waits for the reply, and retries after a timeout (the retry keeps the SAME cid),
    4. unmarshals the result or the remote error.
  The server stub (RpcService, one per node) looks the procedure up by name, calls it and marshals the answer.

Call semantics (chosen per client; this is the failure behaviour the milestone asks you to evaluate)
  maybe          one attempt, no retry. A lost request or reply is reported as a failure. The call ran 0 or 1 times.
  at-least-once  "alo": retry until a reply arrives. The call ran 1 or MORE times (a lost reply makes the retry run it again).
  at-most-once   "amo": retry with the same cid and the server keeps a table cid -> reply, so a duplicate is answered from the
                 table and NOT run again. The call ran 0 or 1 times, and exactly once whenever the client got a reply.
                 The table is in memory: it is lost if the server restarts (stated limit).

Wire cost
  One call = one request message + one reply message, a new TCP connection each (the transport of Milestones 1-10).
  BatchingClient (the Milestone 11 improvement) puts many calls into ONE request and answers them in ONE reply, so the
  connection and the envelope are paid once per batch instead of once per call.

Messages: RPC_CALL {cid, proc, args, sem}   RPC_BATCH {calls: [..]}   RPC_CONFIG {reply_loss, dedup}
          reply RPC_REPLY {ok, result, err, exec_ms}  or  {results: [..]}
"""
import asyncio
import random
import time
import uuid
from collections import OrderedDict

RPC_TYPES = ("RPC_CALL", "RPC_BATCH", "RPC_CONFIG")


# ===================================================================== server side
class RpcService:
    """Server stub and procedure table. Every node has one."""

    def __init__(self, node):
        self.node = node
        self.procs = {}
        self.seen = OrderedDict()                 # cid -> finished reply (dict) or a Future while the call is running
        self.max_seen = 20000
        self.cfg = {"reply_loss": 0.0, "dedup": True}
        self.rng = random.Random(node.cfg["seed"] + node.port + 7)
        self.counters = {}                        # the shared counters used by the "incr" procedure
        self.n = {"calls": 0, "executed": 0, "dup_suppressed": 0, "errors": 0, "replies_dropped": 0,
                  "batches": 0, "batched_calls": 0}
        self.register("echo", self._echo)
        self.register("incr", self._incr)
        self.register("get_counter", lambda key: self.counters.get(key, 0))
        self.register("work", self._work)
        self.register("rpc_stats", lambda: dict(self.n))

    # -------------------------------------------------------------- procedure table
    def register(self, name, fn):
        """fn(**args) may be a plain function or a coroutine function and must return a JSON value."""
        self.procs[name] = fn

    @staticmethod
    def _echo(data=None):
        return data

    def _incr(self, key, by=1):                   # NOT idempotent: running it twice counts twice
        self.counters[key] = self.counters.get(key, 0) + by
        return self.counters[key]

    @staticmethod
    async def _work(ms=1.0):
        await asyncio.sleep(ms / 1000.0)
        return ms

    # -------------------------------------------------------------- dispatch
    async def handle(self, m):
        t = m.type
        if t == "RPC_CONFIG":
            self.cfg.update(m.payload)
            return self.node.msg(m.sender, "ACK")
        if t == "RPC_CALL":
            res = await self._serve(m.payload)
        elif t == "RPC_BATCH":
            calls = m.payload["calls"]
            self.n["batches"] += 1
            self.n["batched_calls"] += len(calls)
            res = {"results": [await self._serve(c) for c in calls]}
        else:
            return None
        if self.cfg["reply_loss"] and self.rng.random() < self.cfg["reply_loss"]:
            self.n["replies_dropped"] += 1        # the procedure HAS run; the client never hears about it
            return None
        return self.node.msg(m.sender, "RPC_REPLY", res)

    async def _serve(self, p):
        self.n["calls"] += 1
        cid, proc, args, sem = p["cid"], p["proc"], p.get("args") or {}, p.get("sem", "amo")
        if sem == "amo" and self.cfg["dedup"]:
            e = self.seen.get(cid)
            if e is not None:                                         # a retry of a call we already know
                self.n["dup_suppressed"] += 1
                return await e if isinstance(e, asyncio.Future) else e
            fut = asyncio.get_running_loop().create_future()
            self.seen[cid] = fut                                      # registered BEFORE running: a second copy that
            res = await self._execute(proc, args)                     # arrives while we run waits for this result
            fut.set_result(res)
            self.seen[cid] = res
            while len(self.seen) > self.max_seen:
                self.seen.popitem(last=False)
            return res
        return await self._execute(proc, args)

    async def _execute(self, proc, args):
        t0 = time.perf_counter()
        fn = self.procs.get(proc)
        if fn is None:
            self.n["errors"] += 1
            return {"ok": False, "err": "NO_SUCH_PROC", "exec_ms": 0.0}
        try:
            r = fn(**args)
            if asyncio.iscoroutine(r):
                r = await r
            self.n["executed"] += 1
            return {"ok": True, "result": r, "exec_ms": round(1000 * (time.perf_counter() - t0), 3)}
        except Exception as e:                                        # a remote exception becomes an error reply
            self.n["errors"] += 1
            return {"ok": False, "err": f"{type(e).__name__}: {e}", "exec_ms": round(1000 * (time.perf_counter() - t0), 3)}

    def stats(self):
        return {"rpc_" + k: v for k, v in self.n.items()}


# ===================================================================== client side
class RpcClient:
    """Client stub for ONE target node."""

    def __init__(self, node, target, sem="amo", timeout=0.25, retries=4, emulate_timeout=True):
        assert sem in ("maybe", "alo", "amo")
        self.node, self.target, self.sem = node, target, sem
        self.timeout, self.retries, self.emulate_timeout = timeout, retries, emulate_timeout
        self.boot = uuid.uuid4().hex[:6]
        self.seq = 0
        self.m = {"calls": 0, "attempts": 0, "retries": 0, "failed": 0, "msgs_out": 0, "bytes_out": 0, "bytes_in": 0}

    def _cid(self):
        self.seq += 1
        return f"{self.node.name}.{self.boot}.{self.seq}"

    async def _round_trip(self, typ, payload):
        """One attempt: send, wait. A lost message costs a full timeout (as on a real network), see emulate_timeout."""
        m = self.node.msg(self.target, typ, payload)
        self.m["msgs_out"] += 1
        self.m["bytes_out"] += len(m.encode())
        t0 = time.perf_counter()
        r = await self.node.send(self.target, m, wait_reply=True, timeout=self.timeout)
        if r is None:
            if self.emulate_timeout:
                await asyncio.sleep(max(0.0, self.timeout - (time.perf_counter() - t0)))
            return None
        self.m["bytes_in"] += len(r.encode())
        return r.payload

    async def call(self, proc, **args):
        """Returns {ok, result, err, attempts, lat, bytes_out, bytes_in, exec_ms}."""
        self.m["calls"] += 1
        payload = {"cid": self._cid(), "proc": proc, "args": args, "sem": self.sem}
        out = {"ok": False, "result": None, "err": "TIMEOUT", "attempts": 0, "exec_ms": None}
        b0, i0 = self.m["bytes_out"], self.m["bytes_in"]
        t0 = time.perf_counter()
        for a in range(1 if self.sem == "maybe" else 1 + self.retries):
            out["attempts"] += 1
            self.m["attempts"] += 1
            if a:
                self.m["retries"] += 1
            r = await self._round_trip("RPC_CALL", payload)
            if r is not None:
                out.update(ok=r.get("ok", False), result=r.get("result"), err=r.get("err"), exec_ms=r.get("exec_ms"))
                break
        if not out["ok"]:
            self.m["failed"] += 1
        out["lat"] = time.perf_counter() - t0
        out["bytes_out"], out["bytes_in"] = self.m["bytes_out"] - b0, self.m["bytes_in"] - i0
        return out

    async def batch(self, calls):
        """calls = [(proc, args), ...] -> one request, one reply, a list of result dicts in the same order."""
        payload = {"calls": [{"cid": self._cid(), "proc": p, "args": a, "sem": self.sem} for p, a in calls]}
        self.m["calls"] += len(calls)
        for a in range(1 if self.sem == "maybe" else 1 + self.retries):
            self.m["attempts"] += 1
            if a:
                self.m["retries"] += 1
            r = await self._round_trip("RPC_BATCH", payload)
            if r is not None:
                return r["results"]
        self.m["failed"] += len(calls)
        return [{"ok": False, "err": "TIMEOUT", "result": None} for _ in calls]

    def stub(self, prefix=""):
        return Stub(self, prefix)


class Stub:
    """stub = client.stub("dsm");  await stub.read(name="x")   calls the remote procedure "dsm.read"."""

    def __init__(self, client, prefix=""):
        self._client, self._prefix = client, prefix

    def __getattr__(self, name):
        proc = f"{self._prefix}.{name}" if self._prefix else name

        async def _call(**kw):
            return await self._client.call(proc, **kw)
        return _call


class BatchingClient:
    """The Milestone 11 improvement: coalesce calls made within `window_s` (or until `max_batch` are waiting) into ONE
    RPC_BATCH. Cost: a call can wait up to `window_s` before it is sent. Gain: one connection, one envelope and one
    reply for up to `max_batch` calls."""

    def __init__(self, client, window_s=0.005, max_batch=32):
        self.client, self.window_s, self.max_batch = client, window_s, max_batch
        self.q, self.timer = [], None
        self.batches = 0

    async def call(self, proc, **args):
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        t0 = time.perf_counter()
        self.q.append((proc, args, fut))
        if len(self.q) >= self.max_batch:
            self._flush()
        elif self.timer is None:
            self.timer = loop.call_later(self.window_s, self._flush)
        r = await fut
        r["lat"] = time.perf_counter() - t0
        return r

    def _flush(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        q, self.q = self.q, []
        if q:
            asyncio.ensure_future(self._send(q))

    async def _send(self, q):
        self.batches += 1
        try:
            results = await self.client.batch([(p, a) for p, a, _ in q])
        except Exception as e:
            results = [{"ok": False, "err": f"BATCH_FAILED: {e}", "result": None}] * len(q)
        for (_, _, fut), r in zip(q, results):
            if not fut.done():
                fut.set_result(dict(r))
