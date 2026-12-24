import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest


@pytest.fixture
def push_endpoint():
    """A local HTTP server that records push requests.

    It answers with the next of ``endpoint.statuses`` or, when they run out, with ``endpoint.status``.
    """

    class Endpoint:
        status = 204
        statuses: list[int] = []
        seconds = 0.0
        requests: list[dict] = []
        bodies: list[bytes] = []
        paths: list[str] = []
        headers: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            Endpoint.bodies.append(body)
            Endpoint.paths.append(self.path)
            Endpoint.requests.append(json.loads(body) if body.startswith(b"{") else {})
            Endpoint.headers.append(dict(self.headers))
            time.sleep(Endpoint.seconds)
            status = Endpoint.statuses.pop(0) if Endpoint.statuses else Endpoint.status
            self.send_response(status)
            if 300 <= status < 400:
                self.send_header("Location", "/elsewhere")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
    thread.start()
    Endpoint.url = f"http://127.0.0.1:{server.server_port}/pubsub/push"
    yield Endpoint
    server.shutdown()
    server.server_close()
