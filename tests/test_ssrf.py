"""T16: no webhook may be aimed at this server or its private network."""

import pytest

from relayq.webhooks.ssrf import UnsafeTarget, find_addresses, is_public, parse_target


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "0.0.0.0",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",  # cloud credentials
        "100.64.0.1",  # carrier NAT
        "224.0.0.1",  # multicast
        "255.255.255.255",
        "::1",
        "::",
        "fe80::1",
        "fe80::1%eth0",
        "fc00::1",
        "fd00:ec2::254",  # cloud credentials over IPv6
        "ff02::1",
        "::ffff:169.254.169.254",
        "::ffff:127.0.0.1",
        # Three that the check in SPEC.md 7.4 lets through.
        "64:ff9b::a9fe:a9fe",  # NAT64 form of 169.254.169.254
        "::169.254.169.254",
        "fec0::1",
    ],
)
def test_t16_addresses_that_are_not_public(address):
    assert not is_public(address)


@pytest.mark.parametrize(
    "address", ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111", "::ffff:8.8.8.8"]
)
def test_public_addresses_are_allowed(address):
    assert is_public(address)


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/",
        "https://example.com:8443/",
        "https://example.com:80/",
        "ftp://example.com/",
        "https://user:password@example.com/",
        "https://",
        "https:///path",
        "example.com",
        "",
        "https://exa mple.com/",
        "https://example.com/\x00",
        "https://[::1/",
        "https://example.com:99999/",
        "https://example.com/" + "a" * 2048,
    ],
)
def test_urls_that_are_refused(url):
    with pytest.raises(UnsafeTarget):
        parse_target(url, allow_insecure=False)


@pytest.mark.parametrize("url", ["https://example.com/hook?a=1", "https://example.com:443/hook"])
def test_https_on_port_443_is_allowed(url):
    assert parse_target(url, allow_insecure=False).host == "example.com"


def test_insecure_mode_allows_plain_http_on_any_port_but_nothing_stranger():
    assert parse_target("http://localhost:8000/", allow_insecure=True).port == 8000
    with pytest.raises(UnsafeTarget):
        parse_target("ftp://localhost/", allow_insecure=True)


async def addresses_of(url, **resolver):
    parsed = parse_target(url, allow_insecure=False)
    return await find_addresses(parsed, allow_insecure=False, **resolver)


def resolves_to(*addresses):
    async def resolve(host, port):
        return list(addresses)

    return resolve


async def test_t16_one_private_address_among_public_ones_is_enough_to_refuse():
    url = "https://example.com/"

    allowed = await addresses_of(url, resolve=resolves_to("8.8.8.8", "1.1.1.1"))
    assert allowed == ["8.8.8.8", "1.1.1.1"]
    with pytest.raises(UnsafeTarget, match="not public"):
        await addresses_of(url, resolve=resolves_to("8.8.8.8", "10.0.0.1"))


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "[::1]", "2130706433", "0x7f.1"])
async def test_t16_names_and_spellings_of_this_machine_are_refused_by_real_dns(host):
    with pytest.raises(UnsafeTarget):
        await addresses_of(f"https://{host}/")


async def test_name_that_does_not_exist_is_refused():
    with pytest.raises(UnsafeTarget, match="cannot find"):
        await addresses_of("https://no-such-host.invalid/")
