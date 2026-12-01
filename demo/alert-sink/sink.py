"""Stand-in for Slack in the demo: prints every notification Grafana sends.

    docker compose logs -f alert-sink
"""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            body = {}
        for alert in body.get("alerts", []):
            labels, notes = alert.get("labels", {}), alert.get("annotations", {})
            status = alert.get("status", "?").upper()
            print(f"[{status:8}] {labels.get('alertname', '')} -> {notes.get('summary', '')}", flush=True)
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("alert-sink listening on :8080 (Grafana webhook contact point)", flush=True)
    HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
