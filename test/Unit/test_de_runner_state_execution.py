import pytest

from taf.DE.DE_Runner import DE_Runner


@pytest.mark.parametrize(
    "raw_value, expected",
    [
        ("'40'", ["40"]),
        ("'40','66'", ["40", "66"]),
        ("('40','66')", ["40", "66"]),
        ("['40', '66']", ["40", "66"]),
        ("40,66", ["40", "66"]),
        ("", []),
        (None, []),
    ],
)
def test_parse_parameter_list(raw_value, expected):
    # Verify the parser handles scalar, tuple/list, comma-separated, and empty inputs.
    assert DE_Runner._parse_parameter_list(raw_value, "state_code") == expected


@pytest.mark.parametrize("state_count", [1, 2, 53])
def test_one_to_53_states_are_state_specific(state_count):
    # The upper boundary is inclusive: 53 states is still state-specific.
    runner = DE_Runner.__new__(DE_Runner)
    runner.ade_state_codes = [f"{i:02d}" for i in range(state_count)]
    runner.ade_run_ids = ["9999"] * state_count
    runner._configure_ade_execution_scope()
    assert runner.national_run == 0


@pytest.mark.parametrize("state_count", [54, 55, 60])
def test_54_or_more_states_are_national(state_count):
    # At 54 states, ADE switches to national execution and removes the state filter.
    runner = DE_Runner.__new__(DE_Runner)
    runner.ade_state_codes = [f"{i:02d}" for i in range(state_count)]
    runner.ade_run_ids = ["9999"]
    runner._configure_ade_execution_scope()
    assert runner.national_run == 1
    assert runner._ade_state_filter_sql() == ""


@pytest.mark.parametrize(
    "states, run_ids",
    [
        (["40", "66"], ["9999"]),
        (["40"], ["9999", "10000"]),
        ([f"{i:02d}" for i in range(53)], ["9999"] * 52),
    ],
)
def test_state_specific_runs_require_one_run_id_per_state(states, run_ids):
    # A state-specific run must have exactly one run ID for each selected state.
    runner = DE_Runner.__new__(DE_Runner)
    runner.ade_state_codes = states
    runner.ade_run_ids = run_ids
    with pytest.raises(ValueError, match="exactly one run ID"):
        runner._configure_ade_execution_scope()


def test_state_specific_filter_contains_only_selected_states():
    # Confirm the generated SQL predicate contains the requested states only.
    runner = DE_Runner.__new__(DE_Runner)
    runner.ade_state_codes = ["40", "66"]
    runner.ade_run_ids = ["9999", "9999"]
    runner._configure_ade_execution_scope()
    assert runner._ade_state_filter_sql() == "b.submtg_state_cd IN ('40', '66')"


def test_invalid_state_code_is_rejected_for_state_specific_run():
    # State-specific ADE inputs must use two-digit T-MSIS state codes.
    runner = DE_Runner.__new__(DE_Runner)
    runner.ade_state_codes = ["40", "ABC"]
    runner.ade_run_ids = ["9999", "9999"]
    with pytest.raises(ValueError, match="two-digit state codes"):
        runner._configure_ade_execution_scope()