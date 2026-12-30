"""How long to wait before trying a failed job again."""

import random


def backoff(attempt: int) -> float:
    """Seconds to wait after failed attempt number `attempt` (the first is 1).

    The step grows from 5 seconds to 10 hours. The result is a random point in
    the upper half of the step, so that jobs which failed together do not all
    come back at the same instant.
    """
    step = min(36_000, 5 * 4 ** (attempt - 1))
    return random.uniform(step / 2, step)
