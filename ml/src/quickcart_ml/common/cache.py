"""Model cache: successful loads are cached for good; failures are retried after `retry_seconds` (never cached forever)."""
from __future__ import annotations
import time


class ModelCache:
    def __init__(self, retry_seconds: float = 30.0):
        self.retry = retry_seconds; self._ok: dict = {}; self._fail: dict = {}

    def get(self, path, loader):
        path = str(path)
        if path in self._ok:
            return self._ok[path]
        failed_at = self._fail.get(path)
        if failed_at is not None and time.monotonic() - failed_at < self.retry:
            return None
        try:
            obj = loader(path); self._ok[path] = obj; self._fail.pop(path, None); return obj
        except Exception:
            self._fail[path] = time.monotonic(); return None

    def clear(self):
        self._ok.clear(); self._fail.clear()
