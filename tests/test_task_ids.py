import pytest

from task_ids import canonical_task_id


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("123", 123),
        (" 123 ", 123),
        ("00123", 123),
        (123, 123),
    ],
)
def test_canonical_task_id_accepts_supported_representations(value, expected):
    assert canonical_task_id(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        " ",
        True,
        False,
        123.0,
        "123.0",
        "1e3",
        "+123",
        "-123",
        "abc",
        0,
        -1,
        2_147_483_648,
    ],
)
def test_canonical_task_id_rejects_unsupported_values(value):
    with pytest.raises(ValueError):
        canonical_task_id(value)
