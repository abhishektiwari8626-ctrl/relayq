import base64
import re
import time

import pytest
from standardwebhooks import Webhook, WebhookVerificationError

from relayq.webhooks.signing import new_secret, sign


def headers(signature, timestamp, webhook_id="evt_1"):
    return {
        "webhook-id": webhook_id,
        "webhook-timestamp": str(timestamp),
        "webhook-signature": signature,
    }


def test_new_secrets_are_32_random_bytes_in_the_standard_format():
    first, second = new_secret(), new_secret()

    assert first != second
    assert re.fullmatch(r"whsec_[A-Za-z0-9+/]{43}=", first)
    assert len(base64.b64decode(first.removeprefix("whsec_"))) == 32


def test_the_official_library_accepts_our_signature():
    secret, now, body = new_secret(), int(time.time()), '{"type":"order.paid", "note":"é"}'.encode()

    signature = sign(secret, "evt_1", now, body)

    Webhook(secret).verify(body, headers(signature, now))


@pytest.mark.parametrize("change", ["body", "id", "timestamp", "secret"])
def test_the_official_library_refuses_anything_that_was_changed(change):
    secret, now, body = new_secret(), int(time.time()), b'{"type":"order.paid"}'
    signature = sign(secret, "evt_1", now, body)

    received = headers(
        signature,
        now + 1 if change == "timestamp" else now,
        "evt_2" if change == "id" else "evt_1",
    )
    with pytest.raises(WebhookVerificationError):
        Webhook(new_secret() if change == "secret" else secret).verify(
            b'{"type":"order.fake"}' if change == "body" else body, received
        )
