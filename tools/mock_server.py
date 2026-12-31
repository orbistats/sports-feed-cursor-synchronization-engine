"""Local mock of the customer feed, serving SYNTHETIC data. For development only."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

BATCHES = json.loads((Path(__file__).parents[1] / "samples/synthetic_batches.json")
                     .read_text(encoding="utf-8"))["batches"]
KEY = "local-demo-key"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlparse(self.path)
        if self.headers.get("X-Customer-Key") != KEY:
            return self.reply(401, {"ok": False})
        if url.path == "/api/customer/ping":
            return self.reply(200, {"ok": True})
        if url.path != "/api/customer/provider-data":
            return self.reply(404, {"ok": False})
        since = parse_qs(url.query).get("since", ["0"])[0]
        self.reply(200, BATCHES.get(since, {"ok": True, "messages": [], "cursor": since}))

    def reply(self, status, body):
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


if __name__ == "__main__":
    print(f"mock feed on http://127.0.0.1:8099  key={KEY}")
    ThreadingHTTPServer(("127.0.0.1", 8099), Handler).serve_forever()
