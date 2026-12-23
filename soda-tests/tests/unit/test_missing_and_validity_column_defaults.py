"""Column missing/validity settings apply per field as check defaults."""

from types import SimpleNamespace

from soda_core.contracts.impl.contract_verification_impl import MissingAndValidity

FIELDS = (
    "missing_values",
    "missing_format",
    "invalid_values",
    "invalid_format",
    "valid_values",
    "valid_format",
    "valid_min",
    "valid_max",
    "valid_length",
    "valid_min_length",
    "valid_max_length",
    "valid_reference_data",
)


def _missing_and_validity(**overrides) -> MissingAndValidity:
    mv = MissingAndValidity.__new__(MissingAndValidity)
    for field in FIELDS:
        setattr(mv, field, None)
    for key, value in overrides.items():
        setattr(mv, key, value)
    return mv


def _apply(check: MissingAndValidity, column: MissingAndValidity) -> MissingAndValidity:
    check.apply_column_defaults(SimpleNamespace(missing_and_validity=column))
    return check


def test_check_validity_field_keeps_other_column_validity_defaults():
    check = _apply(
        _missing_and_validity(valid_min_length=1),
        _missing_and_validity(valid_values=["a", "b"], valid_max_length=5),
    )
    assert check.valid_min_length == 1
    assert check.valid_values == ["a", "b"]
    assert check.valid_max_length == 5


def test_check_missing_field_keeps_other_column_missing_defaults():
    check = _apply(
        _missing_and_validity(missing_format="check-format"),
        _missing_and_validity(missing_values=["NA"]),
    )
    assert check.missing_format == "check-format"
    assert check.missing_values == ["NA"]


def test_check_field_wins_over_column_default_for_same_field():
    check = _apply(
        _missing_and_validity(valid_values=["x"], missing_values=[]),
        _missing_and_validity(valid_values=["a", "b"], missing_values=["NA"], valid_min=0),
    )
    assert check.valid_values == ["x"]
    assert check.missing_values == []
    assert check.valid_min == 0


def test_column_defaults_apply_when_check_sets_nothing():
    check = _apply(
        _missing_and_validity(),
        _missing_and_validity(missing_values=["NA"], valid_min=0, valid_max=10),
    )
    assert check.missing_values == ["NA"]
    assert check.valid_min == 0
    assert check.valid_max == 10
