import threading
import time

_READ_CHUNK_SIZE = 64 * 1024


class BandwidthLimiter:

    def __init__(self, bytes_per_second: int):
        self.bytes_per_second = bytes_per_second
        self._lock = threading.Lock()
        self._next_available = 0.0

    def throttle(self, amount: int) -> None:
        if amount <= 0:
            return
        with self._lock:
            now = time.monotonic()
            self._next_available = (
                max(now, self._next_available) + amount / self.bytes_per_second
            )
            time.sleep(self._next_available - now)


def read_s3_body(body, limiter: BandwidthLimiter | None) -> bytes:
    try:
        if limiter is None:
            return body.read()
        data = bytearray()
        while chunk := body.read(_READ_CHUNK_SIZE):
            limiter.throttle(len(chunk))
            data.extend(chunk)
        return bytes(data)
    finally:
        body.close()
