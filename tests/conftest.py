import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest


@pytest.fixture
def push_endpoint():
    """A local HTTP server that records push requests and answers with ``endpoint.status``."""

    class Endpoint:
        status = 204
        requests: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            Endpoint.requests.append(json.loads(body))
            self.send_response(Endpoint.status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    Endpoint.requests = []
    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    Endpoint.url = f"http://127.0.0.1:{server.server_port}/pubsub/push"
    yield Endpoint
    server.shutdown()
    server.server_close()
