"""Milestone 11: a REST front door for the tower system (HTTP/1.1 + JSON, standard library only).

Runs on the core node when cfg["rest"] = {"port": N} is present. It exists for two reasons:
  1. the milestone asks for "gRPC/REST where appropriate": REST is the interface a dashboard, a mobile app or a
     field technician's tool would use, while RPC (services/rpc.py) is what the nodes use among themselves.
  2. it lets the experiment compare the wire cost of the SAME operation over RPC and over REST.

  GET  /health           -> {"ok": true, "node": "core"}
  POST /echo             body {"data": ...}  -> {"data": ...}              (benchmark operation, same as the RPC "echo")
  GET  /state/<name>     -> {"ok", "v", "val", "hit"}                     (reads the shared state, services/dsm.py)
  PUT  /state/<name>     body {"val": ...}   -> {"ok", "v", "val"}        (writes it)

One request per connection (Connection: close), like the RPC transport, so the comparison is fair: what differs is the
envelope (HTTP request line and headers against one JSON line), not the connection handling.

gRPC is NOT implemented here (it needs the grpcio package and protobuf code generation). It is compared by reasoning in
the report, not by measurement: HTTP/2 multiplexing and binary protobuf would cut header and marshalling cost.
"""
import asyncio
import json
import time

REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed", 503: "Service Unavailable"}


class RestGateway:
    def __init__(self, node):
        self.node = node
        self.cfg = node.cfg.get("rest") or {}
        self.enabled = bool(self.cfg.get("port")) and node.role == "core"
        self.server = None
        self.n = {"requests": 0, "errors": 0}

    async def start(self):
        if self.enabled:
            self.server = await asyncio.start_server(self._conn, "127.0.0.1", self.cfg["port"])

    async def _conn(self, reader, writer):
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            lines = head.decode("latin-1").split("\r\n")
            method, path, _ = lines[0].split(" ", 2)
            hdr = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    hdr[k.strip().lower()] = v.strip()
            body = await reader.readexactly(int(hdr.get("content-length", 0))) if int(hdr.get("content-length", 0)) else b""
            self.n["requests"] += 1
            status, obj = await self.route(method, path, body)
            data = json.dumps(obj).encode()
            writer.write((f"HTTP/1.1 {status} {REASONS.get(status, '')}\r\nContent-Type: application/json\r\n"
                          f"Content-Length: {len(data)}\r\nConnection: close\r\n\r\n").encode() + data)
            await writer.drain()
        except Exception:
            self.n["errors"] += 1
        finally:
            writer.close()

    async def route(self, method, path, body):
        try:
            obj = json.loads(body) if body else {}
        except ValueError:
            return 400, {"ok": False, "err": "BAD_JSON"}
        if path == "/health" and method == "GET":
            return 200, {"ok": True, "node": self.node.name}
        if path == "/echo" and method == "POST":
            return 200, {"data": obj.get("data")}
        if path.startswith("/state/"):
            if not self.node.dsm.enabled:
                return 503, {"ok": False, "err": "DSM_DISABLED"}
            name = path[len("/state/"):]
            if method == "GET":
                return 200, await self.node.dsm.read(name)
            if method == "PUT":
                return 200, await self.node.dsm.write(name, obj.get("val"))
            return 405, {"ok": False, "err": "METHOD"}
        return 404, {"ok": False, "err": "NOT_FOUND"}


async def rest_request(port, method, path, obj=None, link=None):
    """Client side. Applies the emulated link (delay, jitter, loss) once, like Transport.send does.
    Returns {status, body, bytes_out, bytes_in, lat} or None when the request was lost."""
    t0 = time.perf_counter()
    if link is not None:
        d = link.transit()
        if d is None:
            return None
        await asyncio.sleep(d)
    body = json.dumps(obj).encode() if obj is not None else b""
    req = (f"{method} {path} HTTP/1.1\r\nHost: tower\r\nUser-Agent: tower-client/1.0\r\nAccept: application/json\r\n"
           f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode() + body
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 2)
        writer.write(req)
        await writer.drain()
        data = await asyncio.wait_for(reader.read(), 5)
        writer.close()
    except (OSError, asyncio.TimeoutError):
        return None
    status = int(data.split(b" ", 2)[1])
    payload = data.split(b"\r\n\r\n", 1)[1]
    return {"status": status, "body": json.loads(payload) if payload else None, "bytes_out": len(req),
            "bytes_in": len(data), "lat": time.perf_counter() - t0}
