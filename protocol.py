"""Length-prefixed JSON over a blocking stream."""
import json
import socket
import struct
import time

MAX_FRAME = 1 << 20


class Fault(ValueError):
    pass


def encode(message):
    body = json.dumps(message, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode()
    if not 0 < len(body) <= MAX_FRAME:
        raise Fault("FRAME_SIZE")
    return struct.pack("!I", len(body)) + body


def receive(sock, frame_timeout=15):
    first = sock.recv(1)
    if not first:
        raise EOFError
    original = sock.gettimeout()
    deadline = time.monotonic() + frame_timeout

    def exact(size):
        buf = bytearray()
        while len(buf) < size:
            left = deadline - time.monotonic()
            if left <= 0:
                raise socket.timeout
            sock.settimeout(left)
            block = sock.recv(size - len(buf))
            if not block:
                raise EOFError
            buf.extend(block)
        return bytes(buf)

    try:
        size, = struct.unpack("!I", first + exact(3))
        if not 0 < size <= MAX_FRAME:
            raise Fault("FRAME_SIZE")
        body = exact(size)
        try:
            obj = json.loads(body.decode("utf-8"), parse_constant=invalid_constant)
        except (ValueError, RecursionError) as exc:
            raise Fault("BAD_JSON") from exc
        if not isinstance(obj, dict):
            raise Fault("BAD_MESSAGE")
        return obj
    finally:
        sock.settimeout(original)


def invalid_constant(value):
    raise ValueError(value)


def send(sock, message):
    sock.sendall(encode(message))


def field(obj, key, limit=64):
    value = obj.get(key)
    if not isinstance(value, str) or not 0 < len(value) <= limit:
        raise Fault("INVALID_" + key.upper())
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise Fault("INVALID_" + key.upper()) from exc
    return value
