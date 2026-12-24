"""Health checks for Kubernetes, and metrics for Prometheus.

/live   the loop has moved recently. It looks at nothing else: if it checked
        Redis or the broker, one outage would restart every pod.
/ready  the service gets messages and everything it needs answers.
/metrics  everything registered with prometheus_client.
"""

import logging
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest

log = logging.getLogger(__name__)

# Not a label on the scraped target: a label that changes would break every rate() at each change.
READY = Gauge("fraud_service_ready", "1 if the last readiness check passed")

# Longer than any single broker or database call can block.
STUCK_SECONDS = 120


class Health:
    def __init__(self, checks: dict[str, Callable[[], object]], clock: Callable[[], float] = time.monotonic):
        """A check passes if it returns without raising."""
        self._checks = checks
        self._clock = clock
        self._last_beat = clock()
        self._joined = False

    def joined(self) -> None:
        """Before this, the service gets no messages, so it is not ready."""
        self._joined = True

    def beat(self) -> None:
        self._last_beat = self._clock()

    def live(self) -> tuple[bool, str]:
        still = self._clock() - self._last_beat
        return still < STUCK_SECONDS, f"last moved {still:.0f} s ago"

    def ready(self) -> tuple[bool, str]:
        failed = [] if self._joined else ["has not joined the consumer group"]
        for name, check in self._checks.items():
            try:
                check()
            except Exception as error:  # noqa: BLE001 - any failure means not ready
                failed.append(f"{name}: {error}")
        READY.set(not failed)
        return not failed, "; ".join(failed) or "ready"

    def serve(self, port: int) -> ThreadingHTTPServer:
        answers = {"/live": self.live, "/ready": self.ready}

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/metrics":
                    self.send_response(200)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.end_headers()
                    self.wfile.write(generate_latest())
                    return
                if self.path not in answers:
                    self.send_error(404)
                    return
                ok, text = answers[self.path]()
                self.send_response(200 if ok else 503)
                self.end_headers()
                self.wfile.write(f"{text}\n".encode())

            def log_message(self, *_) -> None:
                pass

        server = ThreadingHTTPServer(("", port), Handler)
        server.daemon_threads = True
        Thread(target=server.serve_forever, daemon=True).start()
        return server
