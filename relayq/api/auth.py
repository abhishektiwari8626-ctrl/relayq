"""Who is asking, and what they may see.

The key in API_KEY belongs to whoever runs relayq. It may do everything, for every
customer. Each customer has a key as well, and can only find what is theirs. For
anything else the answer is the same as for something that does not exist.
"""

import hashlib
import hmac
import time
from dataclasses import dataclass

from psycopg import AsyncConnection

from relayq.webhooks import store

SESSION_SECONDS = 12 * 3600


@dataclass(frozen=True, slots=True)
class Caller:
    customer: str | None  # None: everybody's
    operator: bool = False  # whoever runs relayq, also while looking at one customer
    signed_in: bool = True  # False: a stranger who looks at a public dashboard

    @property
    def owner(self) -> str:
        """For whom something new is made."""
        return self.customer or store.DEFAULT


OPERATOR = Caller(None, operator=True)


async def caller_by_key(conn_or_pool, api_key: str, given: str) -> Caller | None:
    if hmac.compare_digest(given.encode(), api_key.encode()):
        return OPERATOR
    if not given.startswith(store.KEY_PREFIX):
        return None  # saves the way to the database
    async with conn_or_pool.connection() as conn:
        customer = await store.customer_by_key(conn, given)
    return Caller(customer) if customer else None


# --- Sessions of the dashboard -----------------------------------------------


def new_session(api_key: str, now: float | None = None, customer: str = "", mark: str = "") -> str:
    """A cookie value that proves the login without containing the key.

    `mark` changes with the customer's key, so a new key also ends the old sessions.
    """
    expires = str(int((time.time() if now is None else now) + SESSION_SECONDS))
    return f"{expires}.{customer}.{_seal(api_key, expires, customer, mark)}"


async def caller_by_session(pool, api_key: str, value: str) -> Caller | None:
    expires, _, rest = value.partition(".")
    customer, _, seal = rest.partition(".")
    if not (expires.isascii() and expires.isdigit()) or int(expires[:12]) <= time.time():
        return None
    mark = ""
    if customer:
        async with pool.connection() as conn:
            mark = await key_mark(conn, customer)
        if not mark:
            return None
    if not hmac.compare_digest(seal.encode(), _seal(api_key, expires, customer, mark).encode()):
        return None
    return Caller(customer) if customer else OPERATOR


async def key_mark(conn: AsyncConnection, customer: str) -> str:
    """Something that stays the same as long as the customer's key does. "" without a key."""
    key_hash = await store.customer_key_hash(conn, customer)
    return key_hash.hex() if key_hash else ""


def _seal(api_key: str, expires: str, customer: str, mark: str) -> str:
    text = f"dashboard session of {customer!r} with {mark!r} until {expires}"
    return hmac.digest(api_key.encode(), text.encode(), hashlib.sha256).hex()
