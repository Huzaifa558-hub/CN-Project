import argparse
import socket
import socketserver
import sqlite3
import threading
import time

from limits import Limits, positive
from metrics import Metrics, resource_snapshot
from protocol import Fault, field, receive, send
from service import Service
from store import DEFAULT_DB, Store


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        sock = self.request
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if self.server.tcp_nodelay:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(10)
        while True:
            try:
                msg = receive(sock)
            except Fault as exc:
                self.server.metrics.event("frame_error", error=str(exc))
                send(sock, {"ok": False, "id": None, "error": str(exc)})
                return
            start = time.monotonic()
            started_at = time.time()
            rid = None
            op = msg.get("op")
            try:
                rid = field(msg, "id")
                if not self.server.limits.requests.acquire(False):
                    raise Fault("BUSY")
                try:
                    reply = self.server.service.handle(msg)
                finally:
                    self.server.limits.requests.release()
                sock.settimeout(90)
            except Fault as exc:
                reply = {"ok": False, "id": rid, "error": str(exc)}
            except sqlite3.Error:
                reply = {"ok": False, "id": rid, "error": "STORAGE_ERROR"}
            self.server.metrics.event("requests", error=reply.get("error"),
                                      latency_ms=round(1000 * (time.monotonic() - start), 3),
                                      queue_depth=self.server.service.store.queue.qsize(),
                                      request_id=rid, operation=op, started_at=started_at,
                                      transport="threaded",
                                      writer_batches=self.server.service.store.batches_committed,
                                      writer_operations=self.server.service.store.operations_committed)
            send(sock, reply)


class Server(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, address, handler, backlog):
        self.request_queue_size = backlog
        super().__init__(address, handler)

    def process_request(self, request, address):
        if not self.limits.connections.acquire(False):
            try:
                request.settimeout(0.2)
                send(request, {"id": None, "ok": False, "error": "BUSY"})
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            self.metrics.event("rejected", error="BUSY")
            return
        try:
            super().process_request(request, address)
        except RuntimeError:
            self.limits.connections.release()
            self.shutdown_request(request)
            self.metrics.event("rejected", error="THREAD_LIMIT")

    def process_request_thread(self, request, address):
        self.metrics.event("accepted")
        try:
            super().process_request_thread(request, address)
        finally:
            self.limits.connections.release()
            self.metrics.event("closed")

    def handle_error(self, request, address):
        import sys
        exc = sys.exception()
        if not isinstance(exc, EOFError):
            self.metrics.event("connection_error", error=type(exc).__name__)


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
    with Server((args.host, args.port), Handler, args.backlog) as server:
        server.tcp_nodelay = args.tcp_nodelay
        store = Store(args.db, args.queue, args.group_commit_size, args.group_commit_window_ms)
        server.service = Service(store)
        server.metrics = Metrics()
        server.limits = Limits(args.connections, args.requests)
        server.metrics.event("ready", port=server.server_address[1], transport="threaded",
                             connections=args.connections, requests=args.requests, queue=args.queue,
                             backlog=args.backlog, tcp_nodelay=args.tcp_nodelay,
                             group_commit_size=args.group_commit_size,
                             group_commit_window_ms=args.group_commit_window_ms)
        stop_metrics = threading.Event()

        def sample_resources():
            while not stop_metrics.wait(1):
                server.metrics.event("resources", resource=resource_snapshot(),
                                     queue_depth=server.service.store.queue.qsize(),
                                         writer_batches=server.service.store.batches_committed,
                                         writer_operations=server.service.store.operations_committed,
                                     transport="threaded")

        sampler = threading.Thread(target=sample_resources, name="resource-sampler", daemon=True)
        sampler.start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop_metrics.set()
            sampler.join()
            server.server_close()
            store.close()


if __name__ == "__main__":
    main()
