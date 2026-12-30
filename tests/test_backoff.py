import pytest

from relayq.queue.backoff import backoff


# Expected values worked out by hand from SPEC.md 7.3: half to all of
# min(36000, 5 * 4^(n-1)) seconds.
@pytest.mark.parametrize(
    ("attempt", "low", "high"),
    [(1, 2.5, 5), (2, 10, 20), (7, 10_240, 20_480), (8, 18_000, 36_000), (5000, 18_000, 36_000)],
)
def test_backoff_is_random_between_half_and_all_of_the_step(attempt, low, high):
    delays = [backoff(attempt) for _ in range(500)]

    assert low <= min(delays) < low + (high - low) * 0.1
    assert high - (high - low) * 0.1 < max(delays) <= high
