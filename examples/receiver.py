"""The smallest receiver that does everything right.

    uv run --with standardwebhooks python examples/receiver.py whsec_...

It checks the signature, ignores webhooks it has already handled, and answers before the
sender loses patience.
"""

import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from standardwebhooks import Webhook, WebhookVerificationError


def make_handler(secret: str, handle) -> type[BaseHTTPRequestHandler]:
    webhook = Webhook(secret)
    # A real receiver keeps the ids in its database, saved together with whatever the
    # webhook changes. This set forgets them when the program ends.
    handled = set()

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers["content-length"]))
            try:
                # Checks the signature, and that the message is not older than five minutes.
                event = webhook.verify(body, dict(self.headers))
            except WebhookVerificationError:
                self._answer(401)
                return
            if self.headers["webhook-id"] not in handled:
                handle(event)
                handled.add(self.headers["webhook-id"])
            self._answer(204)  # also for a repeat, or it would be sent again

        def _answer(self, status: int) -> None:
            self.send_response(status)
            self.send_header("content-length", "0")
            self.end_headers()

        def log_message(self, *_) -> None:
            pass

    return Receiver


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 9000), make_handler(sys.argv[1], print))
    print("Waiting for webhooks on http://127.0.0.1:9000")
    server.serve_forever()
