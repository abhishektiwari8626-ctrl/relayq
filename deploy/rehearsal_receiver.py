"""Prints the id of every webhook, then takes two seconds to answer."""

import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["content-length"]))
        # One write. print() makes several, and parallel requests would mix their lines.
        sys.stdout.write(f"got {self.headers['webhook-id']}\n")
        time.sleep(2)
        self.send_response(200)
        self.end_headers()

    def log_message(self, *_):
        pass


ThreadingHTTPServer(("", 9000), Handler).serve_forever()
