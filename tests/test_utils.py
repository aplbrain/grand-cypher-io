import pytest

from grand_cypher_io import _comma_separated_to_tuple


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("hello", ("hello",)),
        ("hello,,world", ("hello", "", "world")),
        (",,,,", ("", "", "", "", "")),
        ('"hello,world",goodbye', ("hello,world", "goodbye")),
    ],
)
def test_comma_separated_to_tuple(value, expected):
    assert _comma_separated_to_tuple(value) == expected
