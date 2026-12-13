from threading import BoundedSemaphore


class Limits:
    def __init__(self, connections, requests):
        self.connections = BoundedSemaphore(connections)
        self.requests = BoundedSemaphore(requests)


def positive(text):
    value = int(text)
    if value < 1:
        raise ValueError("expected a positive integer")
    return value
