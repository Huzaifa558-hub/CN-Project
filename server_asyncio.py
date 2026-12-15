"""Asyncio TCP transport for Member 2. Exam rules remain in service.Service."""
import argparse
import asyncio
import json
import signal
import socket
import struct
import time
from concurrent.futures import ThreadPoolExecutor

from limits import positive
from metrics import Metrics, resource_snapshot
from protocol import Fault, MAX_FRAME, invalid_constant
from service import Service
from store import DEFAULT_DB, Store


class AsyncServer:
    def __init__(self, service, metrics, connections, requests, tcp_nodelay=True):
        self.service = service
        self.metrics = metrics
        self.connections = asyncio.Semaphore(connections)
        self.requests = asyncio.Semaphore(requests)
        self.executor = ThreadPoolExecutor(max_workers=requests, thread_name_prefix="exam-service")
        self.active = 0
        self.tcp_nodelay = tcp_nodelay
        self.drained = asyncio.Event()
        self.drained.set()
        self.writers = set()

    async def handle_client(self, reader, writer):
        if self.connections.locked():
            payload = json.dumps(
                {"id": None, "ok": False, "error": "BUSY"},
                ensure_ascii=True,
                separators=(",", ":"),
            ).encode("utf-8")
            writer.write(struct.pack("!I", len(payload)) + payload)
            await writer.drain()
            writer.close()
            await writer.wait_closed()
            self.metrics.event("rejected", error="BUSY", transport="asyncio")
            return
        await self.connections.acquire()

        self.active += 1
        self.drained.clear()
        self.writers.add(writer)
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if self.tcp_nodelay:
            if sock is not None:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        peer = writer.get_extra_info("peername")
        self.metrics.event("accepted", peer=str(peer), transport="asyncio")
        first_frame = True
        try:
            while True:
                timeout = 10 if first_frame else 90
                first_byte = await asyncio.wait_for(reader.readexactly(1), timeout=timeout)
                first_frame = False
                frame_deadline = time.monotonic() + 15
                header_tail = await asyncio.wait_for(reader.readexactly(3), timeout=15)
                size = struct.unpack("!I", first_byte + header_tail)[0]
                if not 1 <= size <= MAX_FRAME:
                    raise Fault("FRAME_SIZE")
                remaining = frame_deadline - time.monotonic()
                if remaining <= 0:
                    raise asyncio.TimeoutError
                body = await asyncio.wait_for(reader.readexactly(size), timeout=remaining)
                try:
                    msg = json.loads(body.decode("utf-8"), parse_constant=invalid_constant)
                    if not isinstance(msg, dict):
                        raise Fault("BAD_MESSAGE")
                except Fault:
                    raise
                except (ValueError, UnicodeDecodeError, RecursionError) as exc:
                    raise Fault("BAD_JSON") from exc

                rid = msg.get("id") if isinstance(msg.get("id"), str) else None
                if not rid:
                    raise Fault("INVALID_ID")
                if not isinstance(msg.get("op"), str) or not msg.get("op"):
                    raise Fault("INVALID_OP")

                if self.requests.locked():
                    reply = {"id": rid, "ok": False, "error": "BUSY"}
                    self.metrics.event("requests", error="BUSY", queue_depth=self.service.store.queue.qsize(),
                                       request_id=rid, operation=msg["op"], transport="asyncio")
                else:
                    await self.requests.acquire()
                    start = time.monotonic()
                    started_at = time.time()
                    try:
                        loop = asyncio.get_running_loop()
                        reply = await loop.run_in_executor(self.executor, self.service.handle, msg)
                    except Fault as exc:
                        reply = {"ok": False, "id": rid, "error": str(exc)}
                    except Exception:
                        reply = {"ok": False, "id": rid, "error": "STORAGE_ERROR"}
                    finally:
                        self.requests.release()
                    self.metrics.event(
                        "requests",
                        error=reply.get("error"),
                        latency_ms=round(1000 * (time.monotonic() - start), 3),
                        queue_depth=self.service.store.queue.qsize(),
                        request_id=rid,
                        operation=msg["op"],
                        started_at=started_at,
                        transport="asyncio",
                        writer_batches=self.service.store.batches_committed,
                        writer_operations=self.service.store.operations_committed,
                    )

                payload = json.dumps(reply, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
                writer.write(struct.pack("!I", len(payload)) + payload)
                await writer.drain()
        except asyncio.IncompleteReadError:
            self.metrics.event("connection_error", error="EOF")
        except asyncio.TimeoutError:
            self.metrics.event("connection_error", error="TIMEOUT")
        except Fault as exc:
            try:
                payload = json.dumps(
                    {"ok": False, "id": None, "error": str(exc)},
                    ensure_ascii=True,
                    separators=(",", ":"),
                ).encode("utf-8")
                writer.write(struct.pack("!I", len(payload)) + payload)
                await writer.drain()
            except (OSError, asyncio.CancelledError):
                pass
            self.metrics.event("frame_error", error=str(exc))
        except (OSError, ConnectionResetError):
            self.metrics.event("connection_error", error="DISCONNECT")
        finally:
            self.active -= 1
            self.writers.discard(writer)
            self.connections.release()
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass
            self.metrics.event("closed", transport="asyncio")
            if not self.writers:
                self.drained.set()

    async def close_connections(self):
        for writer in tuple(self.writers):
            writer.close()
        try:
            await asyncio.wait_for(self.drained.wait(), timeout=5)
        except asyncio.TimeoutError:
            for writer in tuple(self.writers):
                writer.close()


async def run(args):
    store = Store(args.db, args.queue)
    service = Service(store)
    metrics = Metrics()
    app = AsyncServer(service, metrics, args.connections, args.requests, args.tcp_nodelay)
    server = await asyncio.start_server(app.handle_client, args.host, args.port, backlog=args.backlog)
    sockets = server.sockets or []
    port = sockets[0].getsockname()[1] if sockets else args.port
    metrics.event("ready", port=port, transport="asyncio",
                  connections=args.connections, requests=args.requests, queue=args.queue,
                  backlog=args.backlog, tcp_nodelay=args.tcp_nodelay,
                  group_commit_size=args.group_commit_size,
                  group_commit_window_ms=args.group_commit_window_ms)

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass

    sampler = asyncio.create_task(sample_metrics(app, metrics))
    try:
        async with server:
            await stop.wait()
    finally:
        server.close()
        await server.wait_closed()
        await app.close_connections()
        sampler.cancel()
        try:
            await sampler
        except asyncio.CancelledError:
            pass
        app.executor.shutdown(wait=True)
        store.close()


async def sample_metrics(app, metrics):
    while True:
        await asyncio.sleep(1)
        metrics.event("resources", resource=resource_snapshot(),
                      active_connections=app.active,
                      queue_depth=app.service.store.queue.qsize(),
                      writer_batches=app.service.store.batches_committed,
                      writer_operations=app.service.store.operations_committed,
                      transport="asyncio")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--connections", type=positive, default=128)
    parser.add_argument("--requests", type=positive, default=64)
    parser.add_argument("--queue", type=positive, default=64)
    parser.add_argument("--backlog", type=positive, default=128)
    parser.add_argument("--tcp-nodelay", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--group-commit-size", type=positive, default=1)
    parser.add_argument("--group-commit-window-ms", type=int, default=0)
    args = parser.parse_args()
    if args.group_commit_window_ms < 0:
        parser.error("--group-commit-window-ms cannot be negative")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
