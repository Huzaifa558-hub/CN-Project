"""Asyncio TCP transport for Member 2. Exam rules remain in service.Service."""
import argparse
import asyncio
import json
import signal
import struct
import time
from concurrent.futures import ThreadPoolExecutor

from limits import positive
from metrics import Metrics
from protocol import Fault, MAX_FRAME, invalid_constant
from service import Service
from store import DEFAULT_DB, Store


class AsyncServer:
    def __init__(self, service, metrics, connections, requests):
        self.service = service
        self.metrics = metrics
        self.connections = asyncio.Semaphore(connections)
        self.requests = asyncio.Semaphore(requests)
        self.executor = ThreadPoolExecutor(max_workers=requests, thread_name_prefix="exam-service")
        self.active = 0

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
        peer = writer.get_extra_info("peername")
        self.metrics.event("accepted", peer=str(peer), transport="asyncio")
        first_frame = True
        try:
            while True:
                timeout = 10 if first_frame else 90
                header = await asyncio.wait_for(reader.readexactly(4), timeout=timeout)
                size = struct.unpack("!I", header)[0]
                if not 1 <= size <= MAX_FRAME:
                    raise Fault("FRAME_SIZE")
                body = await asyncio.wait_for(reader.readexactly(size), timeout=15)
                first_frame = False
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
                    self.metrics.event("requests", error="BUSY", queue_depth=self.service.store.queue.qsize())
                else:
                    await self.requests.acquire()
                    start = time.monotonic()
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
                        transport="asyncio",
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
            self.connections.release()
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass
            self.metrics.event("closed", transport="asyncio")


async def run(args):
    store = Store(args.db, args.queue)
    service = Service(store)
    metrics = Metrics()
    app = AsyncServer(service, metrics, args.connections, args.requests)
    server = await asyncio.start_server(app.handle_client, args.host, args.port)
    sockets = server.sockets or []
    port = sockets[0].getsockname()[1] if sockets else args.port
    metrics.event("ready", port=port, transport="asyncio")

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass

    async with server:
        await stop.wait()
    app.executor.shutdown(wait=True)
    store.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--connections", type=positive, default=128)
    parser.add_argument("--requests", type=positive, default=64)
    parser.add_argument("--queue", type=positive, default=64)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
