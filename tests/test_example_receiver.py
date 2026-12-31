"""The example that people will copy has to be right."""

import threading
import time
from http.server import ThreadingHTTPServer

import httpx
import pytest

from examples.receiver import make_handler
from relayq.webhooks.signing import new_secret, sign

BODY = b'{"type":"order.paid"}'


@pytest.fixture
def receiver():
    secret, events = new_secret(), []
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(secret, events.append))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def send(webhook_id="evt_1", *, key=secret, age=0, body=BODY):
        timestamp = int(time.time()) - age
        headers = {
            "webhook-id": webhook_id,
            "webhook-timestamp": str(timestamp),
            "webhook-signature": sign(key, webhook_id, timestamp, BODY),
        }
        url = f"http://127.0.0.1:{server.server_port}"
        return httpx.post(url, content=body, headers=headers, trust_env=False).status_code

    yield send, events
    server.shutdown()
    server.server_close()


def test_handles_each_webhook_once(receiver):
    send, events = receiver
    assert [send("evt_1"), send("evt_1"), send("evt_2")] == [204, 204, 204]
    assert events == [{"type": "order.paid"}] * 2


@pytest.mark.parametrize(
    "wrong", [{"key": new_secret()}, {"age": 3600}, {"body": b'{"type":"order.refunded"}'}]
)
def test_refuses_what_we_did_not_send(receiver, wrong):
    send, events = receiver
    assert send(**wrong) == 401
    assert events == []
