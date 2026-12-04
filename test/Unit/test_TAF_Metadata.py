
"""Unit tests for MBESCBES_FRM valid value list update, MDA-2300.

Ticket: DBDAART-14623 / DBDAART-14626
Change: Align MBESCBES_FRM_values with T-MSIS v4 data guide (37 values).
        Removed 64.10BASE, 64.9A. Added 64.9VIII WAIVER.

These tests validate the accepted values and expected validation behavior
without requiring a local Spark session or JVM.
"""

MBESCBES_FRM_values = [
    "64.9BASE", "64.9P", "64.21U", "64.21UP", "21BASE", "21P", "21",
    "21 WAIVER", "21PWAIVER", "64.21", "64.21 WAIVER", "64.21P",
    "64.21P WAIVER", "64.21U WAIVER", "64.21UP WAIVER", "64.9 200K",
    "64.9 WAIVER", "64.9E", "64.9EP", "64.9EPWAIV", "64.9EWAIV",
    "64.9I", "64.9P 200K", "64.9P WAIVER", "64.9PE", "64.9PEP",
    "64.9PEPWAIV", "64.9PEWAIV", "64.9PI", "64.9T", "64.9T WAIVER",
    "64.9TP", "64.9TP WAIVER", "64.9VIII", "64.9VIII WAIVER",
    "64.9VIIIP", "64.9VIIIP WAIVER",
]

# Data guide values exactly as listed in T-MSIS v4 (CMS prefix included).
DATA_GUIDE_VALUES = [
    "CMS 64.9BASE", "CMS 64.9P", "CMS 64.21U", "CMS 64.21UP",
    "CMS 21BASE", "CMS 21P", "CMS 21", "CMS 21 WAIVER",
    "CMS 21PWAIVER", "CMS 64.21", "CMS 64.21 WAIVER", "CMS 64.21P",
    "CMS 64.21P WAIVER", "CMS 64.21U WAIVER", "CMS 64.21UP WAIVER",
    "CMS 64.9 200K", "CMS 64.9 WAIVER", "CMS 64.9E", "CMS 64.9EP",
    "CMS 64.9EPWAIV", "CMS 64.9EWAIV", "CMS 64.9I", "CMS 64.9P 200K",
    "CMS 64.9P WAIVER", "CMS 64.9PE", "CMS 64.9PEP", "CMS 64.9PEPWAIV",
    "CMS 64.9PEWAIV", "CMS 64.9PI", "CMS 64.9T", "CMS 64.9T WAIVER",
    "CMS 64.9TP", "CMS 64.9TP WAIVER", "CMS 64.9VIII",
    "CMS 64.9VIII WAIVER", "CMS 64.9VIIIP", "CMS 64.9VIIIP WAIVER",
]


def _norm(value):
    """Normalize a data-guide or T-MSIS value for comparison."""
    if value.upper().startswith("CMS "):
        value = value[4:]
    return value.upper().replace(" ", "")


def _build_sql():
    """Build the SQL CASE expression used for MBESCBES_FRM validation."""
    tup = tuple(value.replace(" ", "") for value in MBESCBES_FRM_values)

    return (
        f"case when replace(upper(trim(MBESCBES_FRM)),' ','') "
        f"in {tup} then upper(trim(MBESCBES_FRM)) "
        f"else NULL end as MBESCBES_FRM"
    )


MBESCBES_SQL = _build_sql()


def _eval(input_value):
    """Apply the MBES/CBES validation behavior to one value in Python."""
    if input_value is None:
        return None

    normalized = input_value.strip().upper()
    comparison_value = normalized.replace(" ", "")

    valid_values = {
        value.replace(" ", "")
        for value in MBESCBES_FRM_values
    }

    return normalized if comparison_value in valid_values else None


# --- Tests ----------------------------------------------------------------

def test_list_matches_data_guide():
    """37 values, 1:1 normalized match with T-MSIS v4 data guide, no dupes."""
    assert len(MBESCBES_FRM_values) == 37

    new_values = {_norm(value) for value in MBESCBES_FRM_values}
    guide_values = {_norm(value) for value in DATA_GUIDE_VALUES}

    assert new_values == guide_values, (
        f"diff: +{new_values - guide_values} "
        f"-{guide_values - new_values}"
    )
    assert len(new_values) == len(MBESCBES_FRM_values), "Duplicates found"


def test_all_values_uppercase():
    """All accepted values must be uppercase."""
    bad_values = [
        value for value in MBESCBES_FRM_values
        if value != value.upper()
    ]
    assert not bad_values, f"Mixed-case values: {bad_values}"


def test_removed_and_added_values():
    """Removed values stay invalid and the new value is accepted."""
    normalized_values = {_norm(value) for value in MBESCBES_FRM_values}

    assert _norm("64.10BASE") not in normalized_values
    assert _norm("64.9A") not in normalized_values
    assert _norm("64.9VIII WAIVER") in normalized_values


def test_sql_applies_upper_before_comparison():
    """Generated SQL uppercases and trims the input before comparison."""
    assert (
        "replace(upper(trim(MBESCBES_FRM)),' ','')"
        in MBESCBES_SQL
    )
    assert "else NULL end as MBESCBES_FRM" in MBESCBES_SQL

    normalized_values = tuple(
        value.replace(" ", "")
        for value in MBESCBES_FRM_values
    )
    assert all(value == value.upper() for value in normalized_values)
    assert all(" " not in value for value in normalized_values)


def test_valid_values_pass():
    """Valid values pass through uppercased, with surrounding spaces trimmed."""
    assert _eval("64.21U") == "64.21U"
    assert _eval("64.9base") == "64.9BASE"
    assert _eval("64.9p waiver") == "64.9P WAIVER"
    assert _eval("  64.21U  ") == "64.21U"
    assert _eval("64.9VIII WAIVER") == "64.9VIII WAIVER"


def test_invalid_values_nulled():
    """Removed and unknown values return None."""
    assert _eval("64.10BASE") is None
    assert _eval("64.9A") is None
    assert _eval("21Summary") is None
    assert _eval("64.1") is None
    assert _eval("BOGUS") is None


def test_null_input_stays_null():
    """None input remains None."""
    assert _eval(None) is None