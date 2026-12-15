import google_crc32c
from hypothesis import given, settings
from hypothesis import strategies as st

from rayferry.crc import crc32c_combine


@given(st.binary(max_size=4096), st.binary(max_size=4096))
@settings(max_examples=300)
def test_combine_matches_crc_of_concatenation(a: bytes, b: bytes) -> None:
    whole = google_crc32c.value(a + b)
    assert crc32c_combine(google_crc32c.value(a), google_crc32c.value(b), len(b)) == whole


@given(st.lists(st.binary(min_size=1, max_size=2048), min_size=1, max_size=20))
def test_combine_folds_many_parts(parts: list[bytes]) -> None:
    crc = google_crc32c.value(parts[0])
    for p in parts[1:]:
        crc = crc32c_combine(crc, google_crc32c.value(p), len(p))
    assert crc == google_crc32c.value(b"".join(parts))


def test_combine_long_second_part() -> None:
    a, b = b"header" * 100, bytes(3 << 20) + b"tail"
    assert crc32c_combine(google_crc32c.value(a), google_crc32c.value(b), len(b)) == (
        google_crc32c.value(a + b))
