"""Milestone 12: TowerFS, a small distributed file system in the style of HDFS (so the design can be compared with the real one).

  NameNode     runs on the core. Holds the namespace  path -> [chunk ids]  and, as SOFT STATE, where every chunk is
               (chunk id -> set of servers). The locations are rebuilt from the chunk servers' block reports after a
               restart, exactly like an HDFS NameNode. The namespace is journaled to disk. It is a single point of
               failure (no standby): stated limit, same as the HDFS cluster of Milestones 9 and 10.
  Chunk server runs on the managers and the cloud. Stores each chunk as a file on its own "disk" (<log_dir>/<node>.chunks/),
               so a restarted server still has its data and reports it. Answers dfs.put_chunk / get_chunk / copy_chunk.
  Client       any node: Dfs.put(path, data, rf) and Dfs.get(path).

Write   1. ask the NameNode for a plan (chunk ids and rf targets per chunk, chosen by the placement policy)
        2. send every chunk to ALL its targets in parallel and wait for every acknowledgement (synchronous replication)
        3. commit to the NameNode the targets that really acknowledged (fewer than rf is allowed: the repair loop fixes it)
Read    1. ask the NameNode where the chunks are   2. read each chunk from a replica (this node first if it holds one, else a
           random one); a replica that does not answer is skipped and the next one is tried (client-side failover)
Failure The NameNode pings every chunk server each monitor_s. A server silent for dead_after seconds is declared dead and
        removed from the locations; every chunk that now has fewer than rf live copies is copied from a surviving holder to
        another live server (re-replication). A chunk with no live copy is LOST (counted). A server that comes back
        reports its chunks; copies above rf are dropped.
Placement round_robin   spread over the servers.
          local_first   the writer's own server first (HDFS default), the rest round robin: the first copy costs no network.

All calls between nodes are RPCs (services/rpc.py, Milestone 11). Procedures: dfs.ping dfs.put_chunk dfs.get_chunk
dfs.copy_chunk dfs.drop_chunk (chunk servers); dfs.nn_create dfs.nn_commit dfs.nn_locate dfs.nn_report dfs.nn_stats
(NameNode); dfs.put_file dfs.get_file (experiment helpers: this node acts as the client and times the operation).
"""
import asyncio
import json
import os
import random
import time
import uuid

from services.rpc import RpcClient


class Dfs:
    def __init__(self, node):
        c = node.cfg.get("dfs") or {}
        self.node = node
        self.enabled = bool(c.get("enabled"))
        self.servers = list(c.get("servers") or [])
        self.chunk_b = int(c.get("chunk_kb", 256)) * 1024
        self.rf = c.get("rf", 2)
        self.placement = c.get("placement", "round_robin")
        self.monitor_s = c.get("monitor_s", 0.5)
        self.dead_after = c.get("dead_after", 1.5)
        self.rereplicate = c.get("rereplicate", True)
        self.repair_batch = c.get("repair_batch", 32)
        self.nn = node.core_name
        self.is_nn = node.name == self.nn
        self.is_server = node.name in self.servers
        self.rng = random.Random(node.cfg["seed"] + node.port + 11)
        self.dir = os.path.join(node.cfg.get("log_dir", "logs"), f"{node.name}.chunks")
        self.have = {}                                   # chunk server: chunk id -> size on disk
        self.files, self.locs, self.chunk_rf = {}, {}, {}    # NameNode
        self.last_seen, self.dead = {}, set()
        self.rr = 0
        self.rpcs = {}
        self.n = {"put": 0, "get": 0, "chunks_written": 0, "chunks_read": 0, "failovers": 0, "rereplicated": 0, "lost": 0,
                  "dead_declared": 0, "dropped_excess": 0, "bytes_stored": 0}

    # ---------------------------------------------------------------- lifecycle
    def start(self):
        if not self.enabled:
            return
        r = self.node.rpc
        for name in ("ping", "put_chunk", "get_chunk", "copy_chunk", "drop_chunk", "nn_create", "nn_commit", "nn_locate",
                     "nn_report", "nn_stats", "put_file", "get_file", "reset", "config"):
            r.register(f"dfs.{name}", getattr(self, "p_" + name))
        if self.is_server:
            os.makedirs(self.dir, exist_ok=True)
            for fn in os.listdir(self.dir):
                self.have[fn] = os.path.getsize(os.path.join(self.dir, fn))
            asyncio.create_task(self._report())
        if self.is_nn:
            self._load_journal()
            for s in self.servers:
                self.last_seen[s] = time.time()
            asyncio.create_task(self._monitor())

    def _rpc(self, target):
        if target not in self.rpcs:
            self.rpcs[target] = RpcClient(self.node, target, sem="amo", timeout=5.0, retries=1, emulate_timeout=False)
        return self.rpcs[target]

    async def _call(self, dest, proc, **kw):
        """Local procedure call when the target is this node (access transparency), RPC otherwise."""
        if dest == self.node.name:
            try:
                r = self.node.rpc.procs[proc](**kw)
                return {"ok": True, "result": (await r) if asyncio.iscoroutine(r) else r}
            except Exception as e:
                return {"ok": False, "result": None, "err": f"{type(e).__name__}: {e}"}
        return await self._rpc(dest).call(proc, **kw)

    # ---------------------------------------------------------------- chunk server procedures
    def p_ping(self):
        return True

    def _path(self, cid):
        return os.path.join(self.dir, cid)

    def p_put_chunk(self, chunk, data):
        with open(self._path(chunk), "w") as f:
            f.write(data)
        if chunk not in self.have:
            self.n["bytes_stored"] += len(data)
        self.have[chunk] = len(data)
        self.n["chunks_written"] += 1
        return True

    def p_get_chunk(self, chunk):
        if chunk not in self.have:
            raise KeyError("NO_SUCH_CHUNK")
        self.n["chunks_read"] += 1
        with open(self._path(chunk)) as f:
            return f.read()

    async def p_copy_chunk(self, chunk, target):
        data = self.p_get_chunk(chunk)
        r = await self._call(target, "dfs.put_chunk", chunk=chunk, data=data)
        return bool(r["ok"])

    def p_drop_chunk(self, chunk):
        if chunk in self.have:
            os.remove(self._path(chunk))
            del self.have[chunk]
            self.n["dropped_excess"] += 1
        return True

    async def _report(self):
        """Block report: tell the NameNode which chunks this server holds (soft state, after every start)."""
        for _ in range(200):
            r = await self._call(self.nn, "dfs.nn_report", node=self.node.name, chunks=sorted(self.have))
            if r["ok"]:
                return
            await asyncio.sleep(0.25)

    # ---------------------------------------------------------------- NameNode
    def _journal(self, rec):
        with open(os.path.join(self.node.cfg.get("log_dir", "logs"), "dfs.journal"), "a") as f:
            f.write(json.dumps(rec) + "\n")

    def _load_journal(self):
        p = os.path.join(self.node.cfg.get("log_dir", "logs"), "dfs.journal")
        if os.path.exists(p):
            for line in open(p):
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                self.files[e["path"]] = e["file"]
                for c in e["file"]["chunks"]:
                    self.chunk_rf[c] = e["file"]["rf"]

    def live(self):
        return [s for s in self.servers if s not in self.dead]

    def _choose(self, k, writer=None, exclude=()):
        cand = [s for s in self.live() if s not in exclude]
        k = min(k, len(cand))
        out = []
        if self.placement == "local_first" and writer in cand:
            out.append(writer)
        start = self.rr % max(1, len(cand))
        self.rr += 1
        for i in range(len(cand)):
            s = cand[(start + i) % len(cand)]
            if s not in out and len(out) < k:
                out.append(s)
        return out

    def p_nn_create(self, path, size, rf=None, writer=None):
        rf = rf or self.rf
        n = max(1, -(-size // self.chunk_b))
        plan = []
        for i in range(n):
            cid = f"{uuid.uuid4().hex[:10]}-{i}"
            self.chunk_rf[cid] = rf
            plan.append({"id": cid, "targets": self._choose(rf, writer),
                         "size": min(self.chunk_b, size - i * self.chunk_b)})
        return {"plan": plan, "chunk_b": self.chunk_b}

    def p_nn_commit(self, path, rf, size, acked):
        chunks = list(acked)
        self.files[path] = {"size": size, "rf": rf, "chunks": chunks}
        for c, nodes in acked.items():
            self.locs.setdefault(c, set()).update(nodes)
        self._journal({"path": path, "file": self.files[path]})
        return True

    def p_nn_locate(self, path):
        f = self.files.get(path)
        if f is None:
            raise FileNotFoundError(path)
        return {"size": f["size"], "chunks": [{"id": c, "nodes": [s for s in self.locs.get(c, ()) if s not in self.dead]}
                                              for c in f["chunks"]]}

    def p_nn_report(self, node, chunks):
        self.last_seen[node] = time.time()
        self.dead.discard(node)
        for c in chunks:
            self.locs.setdefault(c, set()).add(node)
        return True

    def under_replicated(self):
        return [c for c, rf in self.chunk_rf.items() if c in self.locs and 0 < len(self._live_locs(c)) < rf]

    def _live_locs(self, c):
        return [s for s in self.locs.get(c, ()) if s not in self.dead]

    def lost_chunks(self):
        committed = {c for f in self.files.values() for c in f["chunks"]}
        return [c for c in committed if not self._live_locs(c)]

    def p_nn_stats(self):
        return {**self.n, "files": len(self.files), "chunks": len(self.chunk_rf), "under_replicated": len(self.under_replicated()),
                "lost": len(self.lost_chunks()), "dead": sorted(self.dead), "alive": len(self.live())}

    def p_config(self, placement=None, rereplicate=None, dead_after=None):
        if placement is not None:
            self.placement = placement
        if rereplicate is not None:
            self.rereplicate = bool(rereplicate)
        if dead_after is not None:
            self.dead_after = dead_after
        return {"placement": self.placement, "rereplicate": self.rereplicate, "dead_after": self.dead_after}

    def p_reset(self):
        for c in list(self.have):
            try:
                os.remove(self._path(c))
            except OSError:
                pass
        self.have.clear()
        self.files, self.locs, self.chunk_rf, self.dead = {}, {}, {}, set()
        self.last_seen = {s: time.time() for s in self.servers}
        self.n = {k: 0 for k in self.n}
        p = os.path.join(self.node.cfg.get("log_dir", "logs"), "dfs.journal")
        if self.is_nn and os.path.exists(p):
            os.remove(p)
        return True

    async def _monitor(self):
        while True:
            await asyncio.sleep(self.monitor_s)
            await asyncio.gather(*(self._ping(s) for s in self.servers))
            now = time.time()
            for s in self.servers:
                if s not in self.dead and now - self.last_seen.get(s, now) > self.dead_after:
                    self.dead.add(s)
                    self.n["dead_declared"] += 1
                    self.node.log.event("dfs_server_dead", server=s)
            if self.rereplicate and (self.dead or self.under_replicated()):
                try:
                    await self._repair()
                except Exception as e:                                   # a repair bug must never kill the monitor
                    self.node.log.event("dfs_repair_error", err=f"{type(e).__name__}: {e}")

    async def _ping(self, s):
        if await self._ping_once(s):
            self.last_seen[s] = time.time()

    async def _ping_once(self, s):
        c = RpcClient(self.node, s, sem="maybe", timeout=0.3, emulate_timeout=False)
        r = await c.call("dfs.ping")
        return r["ok"]

    async def _repair(self):
        todo = self.under_replicated()[:self.repair_batch]
        for c in self.lost_chunks():
            if c not in getattr(self, "_lost_seen", set()):
                self._lost_seen = getattr(self, "_lost_seen", set()) | {c}
                self.n["lost"] += 1

        async def fix(c):
            live = self._live_locs(c)
            targets = self._choose(self.chunk_rf[c] - len(live), exclude=set(live))
            for t in targets:
                r = await self._call(live[0], "dfs.copy_chunk", chunk=c, target=t)
                if r["ok"] and r["result"]:
                    self.locs[c].add(t)
                    self.n["rereplicated"] += 1
        await asyncio.gather(*(fix(c) for c in todo))
        for c, locs in self.locs.items():                          # copies above rf (a server came back): drop the extra
            live = self._live_locs(c)
            if c in self.chunk_rf and len(live) > self.chunk_rf[c]:
                extra = live[self.chunk_rf[c]:]
                for s in extra:
                    await self._call(s, "dfs.drop_chunk", chunk=c)
                    self.locs[c].discard(s)

    # ---------------------------------------------------------------- client side
    async def put(self, path, data, rf=None):
        """-> {ok, lat, chunks, acks_short}"""
        t0 = time.perf_counter()
        rf = rf or self.rf
        self.n["put"] += 1
        r = await self._call(self.nn, "dfs.nn_create", path=path, size=len(data), rf=rf, writer=self.node.name)
        if not r["ok"]:
            return {"ok": False, "err": "NN_UNREACHABLE", "lat": time.perf_counter() - t0}
        plan, cb = r["result"]["plan"], r["result"]["chunk_b"]
        acked, short = {}, 0

        async def one(i, ch):
            part = data[i * cb:i * cb + ch["size"]]
            res = await asyncio.gather(*(self._call(t, "dfs.put_chunk", chunk=ch["id"], data=part) for t in ch["targets"]))
            ok = [t for t, x in zip(ch["targets"], res) if x["ok"]]
            acked[ch["id"]] = ok

        await asyncio.gather(*(one(i, ch) for i, ch in enumerate(plan)))
        short = sum(1 for c, ok in acked.items() if len(ok) < rf)
        if any(not ok for ok in acked.values()):
            return {"ok": False, "err": "NO_REPLICA_WRITTEN", "lat": time.perf_counter() - t0}
        await self._call(self.nn, "dfs.nn_commit", path=path, rf=rf, size=len(data), acked=acked)
        return {"ok": True, "lat": time.perf_counter() - t0, "chunks": len(plan), "acks_short": short}

    async def get(self, path):
        """-> {ok, size, lat, failovers}"""
        t0 = time.perf_counter()
        self.n["get"] += 1
        r = await self._call(self.nn, "dfs.nn_locate", path=path)
        if not r["ok"]:
            return {"ok": False, "err": "NOT_FOUND", "lat": time.perf_counter() - t0}
        info, failovers = r["result"], 0

        async def one(ch):
            nonlocal failovers
            nodes = list(ch["nodes"])
            self.rng.shuffle(nodes)
            if self.node.name in nodes:
                nodes.remove(self.node.name)
                nodes.insert(0, self.node.name)
            for nd in nodes:
                x = await self._call(nd, "dfs.get_chunk", chunk=ch["id"])
                if x["ok"]:
                    return x["result"]
                failovers += 1
                self.n["failovers"] += 1
            return None

        parts = await asyncio.gather(*(one(ch) for ch in info["chunks"]))
        if any(p is None for p in parts):
            return {"ok": False, "err": "CHUNK_UNAVAILABLE", "lat": time.perf_counter() - t0, "failovers": failovers}
        return {"ok": True, "size": sum(len(p) for p in parts), "lat": time.perf_counter() - t0, "failovers": failovers}

    # experiment helpers: this node is the client, the timing is its own
    async def p_put_file(self, path, size_kb, rf=None):
        r = await self.put(path, "x" * (size_kb * 1024), rf)
        return r

    async def p_get_file(self, path):
        return await self.get(path)

    def stats(self):
        return {"dfs_" + k: v for k, v in self.n.items()}
