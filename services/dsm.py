"""Milestone 11: distributed shared state (the "equivalent distributed state abstraction" of the milestone).

Every node can read and write the same named variables ("site1/fuel", "incidents/open", ...). Each variable has ONE
HOME node (a hash of its name picks it); the home holds the authoritative value and a version number, and decides who
may cache it. A node reads from its own cache when it can: that is the whole point (a hit costs 0 messages).

Coherence protocols (cfg["dsm"]["protocol"], switchable at run time, so the experiment compares them on one cluster)
  nocache      every read goes to the home. The BASELINE: remote state through plain RPC. Always up to date, never cached.
  invalidate   write-invalidate with leases. A read returns the value plus a LEASE (lease_s seconds) and the home records
               the reader as a sharer. Before a write is applied the home sends DSM_INV to every sharer and waits for the
               acknowledgement; only then does the write take effect. Strong: a read that starts after a write was
               acknowledged never sees the old value.
               A sharer that does not answer (crashed, hung, cut off) cannot be asked, so the home waits until that
               sharer's LEASE has run out: after that the sharer must ask again, so it cannot serve the old value.
               A dead sharer therefore stalls writes for at most one lease, never for ever, and consistency is kept.
  update       write-update: the home pushes the NEW value to the sharers (DSM_UPD) before applying the write. Readers
               never miss after a write, writes carry the data to every sharer. Same lease fallback for silent sharers.
  ttl          weak: readers cache for ttl_s seconds and nobody is told about writes. Cheapest, but a read can return a
               value that is up to ttl_s old (bounded staleness). Models the cached resolvers of Milestone 10.

Correctness details that matter
  * Lease times are DURATIONS measured on one clock only. The reader counts from the moment it SENT the request, the
    home counts from the moment it ANSWERED (plus a margin), so the reader's lease always ends first. No clock sync.
  * INV/UPD race: a read reply and an invalidation can cross on the network. DSM_INV carries the version the write is
    about to create ("floor"); a reply older than the floor is used once but never cached.
  * Reads and writes of one variable are serialised at its home (an asyncio.Lock), so a read cannot add a sharer while a
    write is deciding whom to invalidate. Other variables are not blocked.
  * Atomic operations (set, incr, cas) are applied at the home: they are linearizable, and they are what a distributed
    lock or counter needs.

Messages (reply DSM_REPLY): DSM_READ {name}  DSM_WRITE {name, op, args}  DSM_INV {name, v}  DSM_UPD {name, v, val}
                            DSM_CONFIG {protocol, lease_s, ttl_s}  DSM_RESET
Also reachable as RPC procedures dsm.read / dsm.write / dsm.incr / dsm.cas / dsm.config / dsm.reset / dsm.stats /
dsm.bench (the workload agent the experiments run on every node) / dsm.share_write (experiment helper).
"""
import asyncio
import random
import time
import zlib

DSM_TYPES = ("DSM_READ", "DSM_WRITE", "DSM_INV", "DSM_UPD", "DSM_CONFIG", "DSM_RESET")
PROTOCOLS = ("nocache", "invalidate", "update", "ttl")


class Dsm:
    def __init__(self, node):
        c = node.cfg.get("dsm") or {}
        self.node = node
        self.enabled = bool(c.get("enabled"))
        self.homes = list(c.get("homes") or [])
        self.protocol = c.get("protocol", "invalidate")
        self.lease_s = c.get("lease_s", 2.0)
        self.ttl_s = c.get("ttl_s", 0.5)
        self.inv_timeout = c.get("inv_timeout", 0.3)
        self.margin = c.get("margin_s", 0.05)
        self.store, self.dir, self.cache, self.floor, self.locks = {}, {}, {}, {}, {}
        self._zero()

    def _zero(self):
        self.n = {"read": 0, "hit": 0, "miss": 0, "write": 0, "sent": 0, "inv_sent": 0, "upd_sent": 0, "lease_waits": 0,
                  "stall_s": 0.0, "dropped_installs": 0, "local_home": 0}

    # ---------------------------------------------------------------- lifecycle
    def start(self):
        if not self.enabled:
            return
        r = self.node.rpc
        r.register("dsm.read", self.read)
        r.register("dsm.write", self.write)
        r.register("dsm.incr", self.incr)
        r.register("dsm.cas", self.cas)
        r.register("dsm.config", self.configure)
        r.register("dsm.reset", self.reset)
        r.register("dsm.stats", lambda: {**self.n, "protocol": self.protocol})
        r.register("dsm.bench", self.bench)
        r.register("dsm.share_write", self.share_write)

    def configure(self, protocol=None, lease_s=None, ttl_s=None, inv_timeout=None):
        if protocol is not None:
            assert protocol in PROTOCOLS
            self.protocol = protocol
        if lease_s is not None:
            self.lease_s = lease_s
        if ttl_s is not None:
            self.ttl_s = ttl_s
        if inv_timeout is not None:
            self.inv_timeout = inv_timeout
        return {"protocol": self.protocol, "lease_s": self.lease_s, "ttl_s": self.ttl_s}

    def reset(self):
        self.store, self.dir, self.cache, self.floor, self.locks = {}, {}, {}, {}, {}
        self._zero()
        return True

    def home_of(self, name):
        return self.homes[zlib.crc32(name.encode()) % len(self.homes)]

    def _lock(self, name):
        return self.locks.setdefault(name, asyncio.Lock())

    async def _call(self, dest, typ, payload, timeout=0.5):
        self.n["sent"] += 1
        r = await self.node.send(dest, self.node.msg(dest, typ, payload), wait_reply=True, timeout=timeout)
        return r.payload if r is not None else None

    # ---------------------------------------------------------------- client side: what the application calls
    async def read(self, name):
        """-> {ok, v, val, hit}"""
        self.n["read"] += 1
        if self.protocol != "nocache":
            e = self.cache.get(name)
            if e is not None and e["exp"] > time.monotonic():
                self.n["hit"] += 1
                return {"ok": True, "v": e["v"], "val": e["val"], "hit": True}
            self.cache.pop(name, None)
        self.n["miss"] += 1
        home = self.home_of(name)
        t_req = time.monotonic()
        if home == self.node.name:
            self.n["local_home"] += 1
            r = await self._home_read(name, home)
        else:
            r = await self._call(home, "DSM_READ", {"name": name}, timeout=2.0)
            if r is None:
                return {"ok": False, "err": "HOME_UNREACHABLE", "hit": False}
        if r.get("ok") and r.get("lease") and home != self.node.name:
            self._install(name, r["v"], r["val"], t_req + r["lease"])
        return {"ok": bool(r.get("ok")), "v": r.get("v"), "val": r.get("val"), "hit": False, "err": r.get("err")}

    async def write(self, name, val):
        return await self._write(name, "set", {"val": val})

    async def incr(self, name, by=1):
        return await self._write(name, "incr", {"by": by})

    async def cas(self, name, expected, new):
        return await self._write(name, "cas", {"expected": expected, "new": new})

    async def _write(self, name, op, args):
        self.n["write"] += 1
        self.cache.pop(name, None)                                    # my own copy is stale from this moment
        home = self.home_of(name)
        t_req = time.monotonic()
        if home == self.node.name:
            self.n["local_home"] += 1
            r = await self._home_write(name, op, args, home)
        else:
            r = await self._call(home, "DSM_WRITE", {"name": name, "op": op, "args": args}, timeout=10.0)
            if r is None:
                return {"ok": False, "err": "HOME_UNREACHABLE"}
        if r.get("ok") and r.get("lease") and home != self.node.name:
            self._install(name, r["v"], r["val"], t_req + r["lease"])   # write-through: the writer keeps the new copy
        return {"ok": bool(r.get("ok")), "v": r.get("v"), "val": r.get("val"), "err": r.get("err")}

    def _install(self, name, v, val, exp):
        if v < self.floor.get(name, 0):                               # an invalidation for a newer version overtook this reply
            self.n["dropped_installs"] += 1
            return
        cur = self.cache.get(name)
        if cur is not None and cur["v"] > v:                          # never go back to an older version
            return
        self.cache[name] = {"v": v, "val": val, "exp": exp}

    # ---------------------------------------------------------------- home side
    async def _home_read(self, name, reader):
        async with self._lock(name):
            cur = self.store.get(name) or {"v": 0, "val": None}
            reply = {"ok": True, "v": cur["v"], "val": cur["val"]}
            if reader != self.node.name:
                if self.protocol in ("invalidate", "update"):
                    self.dir.setdefault(name, {})[reader] = time.monotonic() + self.lease_s + self.margin
                    reply["lease"] = self.lease_s
                elif self.protocol == "ttl":
                    reply["lease"] = self.ttl_s
            return reply

    async def _home_write(self, name, op, args, writer):
        async with self._lock(name):
            cur = self.store.get(name) or {"v": 0, "val": None}
            if op == "set":
                val = args["val"]
            elif op == "incr":
                val = (cur["val"] or 0) + args.get("by", 1)
            elif op == "cas":
                if cur["val"] != args["expected"]:
                    return {"ok": False, "err": "CAS_FAILED", "v": cur["v"], "val": cur["val"]}
                val = args["new"]
            else:
                return {"ok": False, "err": "BAD_OP"}
            new_v = cur["v"] + 1
            if self.protocol in ("invalidate", "update"):
                await self._revoke(name, writer, new_v, val)
            self.store[name] = {"v": new_v, "val": val}
            reply = {"ok": True, "v": new_v, "val": val}
            if writer != self.node.name:
                if self.protocol in ("invalidate", "update"):
                    self.dir.setdefault(name, {})[writer] = time.monotonic() + self.lease_s + self.margin
                    reply["lease"] = self.lease_s
                elif self.protocol == "ttl":
                    reply["lease"] = self.ttl_s
            return reply

    async def _revoke(self, name, writer, new_v, val):
        """Make every other copy harmless BEFORE the write is applied: invalidate (or update) each live sharer; for a
        sharer that does not answer, wait until its lease has run out."""
        now = time.monotonic()
        sharers = {s: e for s, e in self.dir.get(name, {}).items() if s != writer and e > now}
        self.dir[name] = {}
        if not sharers:
            return
        upd = self.protocol == "update"

        async def one(s):
            self.n["upd_sent" if upd else "inv_sent"] += 1
            payload = {"name": name, "v": new_v, "val": val} if upd else {"name": name, "v": new_v}
            return s, await self._call(s, "DSM_UPD" if upd else "DSM_INV", payload, timeout=self.inv_timeout)

        results = await asyncio.gather(*(one(s) for s in sharers))
        silent = [s for s, r in results if r is None]
        if silent:
            wait = max(sharers[s] for s in silent) - time.monotonic()
            self.n["lease_waits"] += 1
            if wait > 0:
                self.n["stall_s"] += wait
                await asyncio.sleep(wait)                              # its lease ends, then its copy is dead whatever it does
        if upd:                                                       # sharers that took the update remain sharers
            for s, r in results:
                if r is not None:
                    self.dir[name][s] = sharers[s]

    # ---------------------------------------------------------------- message handler
    async def handle(self, m):
        t, p = m.type, m.payload
        if t == "DSM_READ":
            return self.node.msg(m.sender, "DSM_REPLY", await self._home_read(p["name"], m.sender))
        if t == "DSM_WRITE":
            return self.node.msg(m.sender, "DSM_REPLY", await self._home_write(p["name"], p["op"], p["args"], m.sender))
        if t == "DSM_INV":
            self.cache.pop(p["name"], None)
            self.floor[p["name"]] = max(self.floor.get(p["name"], 0), p["v"])
            return self.node.msg(m.sender, "DSM_REPLY", {"ok": True})
        if t == "DSM_UPD":
            e = self.cache.get(p["name"])
            self.floor[p["name"]] = max(self.floor.get(p["name"], 0), p["v"])
            if e is not None and e["exp"] > time.monotonic():         # keep the lease the sharer already has
                if p["v"] > e["v"]:
                    e["v"], e["val"] = p["v"], p["val"]
            return self.node.msg(m.sender, "DSM_REPLY", {"ok": True})
        if t == "DSM_CONFIG":
            return self.node.msg(m.sender, "DSM_REPLY", self.configure(**p))
        if t == "DSM_RESET":
            self.reset()
            return self.node.msg(m.sender, "DSM_REPLY", {"ok": True})
        return None

    def stats(self):
        return {"dsm_" + k: (round(v, 4) if isinstance(v, float) else v) for k, v in self.n.items()}

    # ---------------------------------------------------------------- experiment helpers (run ON the node, so the
    # measured latency is the node's own, not the driver's)
    async def bench(self, names, ops, rate, read_ratio, seed, t0, tag="w"):
        """Open-loop workload: operation i starts at t0 + i/rate. Returns one record per operation:
        [kind, name, start, end, version, ok, hit]. t0 is a wall-clock time shared by all nodes (one machine)."""
        rng = random.Random(seed)
        plan = [(rng.choice(names), rng.random() < read_ratio) for _ in range(ops)]
        recs = []

        async def one(i, name, is_read):
            ts = time.time()
            if is_read:
                r = await self.read(name)
            else:
                r = await self.write(name, f"{tag}{i}")
            recs.append(["r" if is_read else "w", name, ts, time.time(), r.get("v"), int(bool(r.get("ok"))), int(bool(r.get("hit")))])

        tasks = []
        for i, (name, is_read) in enumerate(plan):
            await asyncio.sleep(max(0.0, t0 + i / rate - time.time()))
            tasks.append(asyncio.create_task(one(i, name, is_read)))
        await asyncio.gather(*tasks)
        return {"node": self.node.name, "recs": recs, "counters": dict(self.n)}

    async def share_write(self, name, readers, n, pause=0.0):
        """n times: every node in `readers` reads `name` (so it becomes a sharer), then THIS node writes it.
        Only the write is timed. Returns the write latencies and the invalidations the home sent for them."""
        from services.rpc import RpcClient
        lats = []
        for i in range(n):
            for rd in readers:
                c = RpcClient(self.node, rd, sem="amo", timeout=2.0)
                await c.call("dsm.read", name=name)
            if pause:
                await asyncio.sleep(pause)
            t = time.perf_counter()
            r = await self.write(name, i)
            lats.append(time.perf_counter() - t)
            if not r.get("ok"):
                return {"ok": False, "lats": lats}
        return {"ok": True, "lats": lats}
