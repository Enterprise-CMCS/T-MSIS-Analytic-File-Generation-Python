"""Unit tests for taf.APL.BASE - MDA-1567 Managed Care Plan T-MSIS Tax Identifiers.

SQL-structure tests run anywhere. Tests marked with the `spark` fixture execute the generated
SQL against synthetic temporary views and are skipped when no active Spark session exists.
No INSERT statement is executed.
"""

from datetime import date

import pytest

from taf.APL.BASE import BASE

TAX_ID_COLS = [
    "MC_PLAN_OTHR_ID_TYPE_01",
    "MC_PLAN_OTHR_ID_TYPE_02",
    "MC_PLAN_OTHR_ID_TYPE_03",
    "MC_PLAN_OTHR_ID_01",
    "MC_PLAN_OTHR_ID_02",
    "MC_PLAN_OTHR_ID_03",
]
TARGET_TABLE = "dc_val_data_sources_catalog.taf_v10.taf_ann_pl_base"


class RecordingRunner:
    """Minimal APL_Runner stand-in that records the SQL plan."""

    DA_SCHEMA = "stub_schema"
    DA_RUN_ID = 111
    VERSION = "01"

    def __init__(self, run_stats_only=False):
        self.reporting_period = date(2026, 12, 31)
        self.run_stats_only = run_stats_only
        self.statements = []
        self.logger = type("Logger", (), {"info": lambda *a, **k: None})()

    def append(self, segment, statement):
        self.statements.append(statement)


def plan(run_stats_only=False):
    runner = RecordingRunner(run_stats_only)
    base = BASE(runner)
    base.create()
    base.build()
    return base, runner.statements


def view(statements, name):
    key = f"temporary view {name.lower()} "
    found = [s for s in statements if key in " ".join(s.lower().split()) + " "]
    assert len(found) == 1, name
    return found[0]


# --- SQL structure -------------------------------------------------------------------

def test_basecols_end_with_tax_id_columns_in_layout_order():
    base, _ = plan()
    assert base.basecols[-6:] == TAX_ID_COLS
    assert len(base.basecols) == len(set(base.basecols))


def test_three_slots():
    assert BASE.TAX_ID_SLOTS == 3


def test_tax_id_views_follow_accreditation_and_precede_base():
    _, stmts = plan()
    flat = [" ".join(s.lower().split()) for s in stmts]
    pos = {n: next(i for i, s in enumerate(flat) if f"temporary view {n} " in s + " ")
           for n in ("accreditation_array", "taxid0", "taxid1", "taxid_array", "base_2026")}
    assert pos["accreditation_array"] < pos["taxid0"] < pos["taxid1"] < pos["taxid_array"] < pos["base_2026"]


def test_taxid0_reads_yearly_monthly_mcp():
    _, stmts = plan()
    sql = view(stmts, "TaxId0")
    assert "stub_schema.taf_mcp b" in sql
    assert "max_run_id_MCP_2026" in sql
    assert "select distinct" in sql.lower()


def test_taxid1_orders_by_type_then_id():
    sql = " ".join(view(plan()[1], "TaxId1").split())
    assert "order by MC_PLAN_OTHR_ID_TYPE asc nulls last, MC_PLAN_OTHR_ID asc nulls last" in sql
    assert "partition by SUBMTG_STATE_CD, MC_PLAN_ID" in sql


def test_taxid_array_maps_three_slots_only():
    sql = view(plan()[1], "TaxId_Array")
    for c in TAX_ID_COLS:
        assert f"as {c}" in sql
    assert "MC_PLAN_OTHR_ID_04" not in sql and "MC_PLAN_OTHR_ID_TYPE_04" not in sql


def test_base_year_left_joins_tax_id_array():
    sql = " ".join(view(plan()[1], "base_2026").split())
    assert ("left join TaxId_Array t on a.SUBMTG_STATE_CD = t.SUBMTG_STATE_CD "
            "and a.MC_PLAN_ID = t.MC_PLAN_ID") in sql
    for c in TAX_ID_COLS:
        assert f",t.{c}" in sql


def test_insert_lists_new_columns_once_in_column_list_and_select():
    _, stmts = plan()
    sql = stmts[-1]
    assert "INSERT INTO stub_schema.TAF_ANN_PL_BASE" in sql
    assert "FROM base_2026_final" in sql
    for c in TAX_ID_COLS:
        assert sql.count(c) == 2


def test_run_stats_only_skips_insert():
    _, stmts = plan(run_stats_only=True)
    assert not any(s.strip().upper().startswith("INSERT") for s in stmts)


def test_existing_accreditation_and_contract_logic_still_present():
    _, stmts = plan()
    sql = " ".join(view(stmts, "base_2026").split())
    assert "left join Accreditation_Array c" in sql
    assert "from selected_cntrct_dt) b" in sql
    for c in ("ACRDTN_ORG_05", "ACRDTN_ORG_END_DT_05", "ADDTNL_CNTRCT_PRD_FLAG"):
        assert c in sql


# --- SQL execution on synthetic data ---------------------------------------------------

# (state, plan, month, type, id): monthly taf_mcp records after MCP cleaning
MONTHLY = [
    ("01", "TWO", "01", "02", "S-200"),
    ("01", "TWO", "02", "01", "F-100"),
    *[("01", "REPEAT", f"{m:02d}", "01", "F-1") for m in range(1, 13)],
    ("01", "FOUR", "01", "02", "S-B"),
    ("01", "FOUR", "02", "01", "F-B"),
    ("01", "FOUR", "03", "02", "S-A"),
    ("01", "FOUR", "04", "01", "F-A"),
    ("01", "SAMETYPE", "01", "01", "F-OLD"),
    ("01", "SAMETYPE", "07", "01", "F-NEW"),
    ("01", "NULLTYPE", "01", None, "X-1"),
    ("01", "NULLTYPE", "02", "02", "S-1"),
    ("01", "NULLID", "01", "01", None),
    ("01", "NONE", "01", None, None),
    ("01", "STATEKEY", "01", "01", "F-ST01"),
    ("02", "STATEKEY", "01", "02", "S-ST02"),
    ("01", "OLDRUN", "03", "01", "F-STALE"),  # run not in max_run_id_MCP_2026
]
BASE_PLANS = sorted({(s, p) for s, p, *_ in MONTHLY} | {("01", "NOMCP")})
MAX_RUNS = [(f"2026{m:02d}", st, 500 + m) for m in range(1, 13) for st in ("01", "02")]


def da_run_id(plan_id, month):
    return 999 if plan_id == "OLDRUN" else 500 + int(month)


@pytest.fixture(scope="module")
def spark():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        pytest.skip("pyspark not installed")
    engine = SparkSession.getActiveSession()
    if engine is None:
        pytest.skip("An active Spark session is required for SQL execution tests.")
    return engine


@pytest.fixture(scope="module")
def result(spark):
    rows = [(da_run_id(p, m), s, f"2026{m}", p, t, i) for s, p, m, t, i in MONTHLY]
    spark.createDataFrame(rows, "da_run_id long, submtg_state_cd string, MCP_fil_dt string, "
                          "MC_PLAN_ID string, MC_PLAN_OTHR_ID_TYPE string, MC_PLAN_OTHR_ID string"
                          ).createOrReplaceTempView("mda1567_taf_mcp")
    spark.createDataFrame(MAX_RUNS, "MCP_fil_dt string, submtg_state_cd string, da_run_id long"
                          ).createOrReplaceTempView("max_run_id_MCP_2026")
    # Upstream views consumed by base_2026, reduced to the columns it reads
    spark.createDataFrame([(s, p, None, None) for s, p in BASE_PLANS],
                          "SUBMTG_STATE_CD string, MC_PLAN_ID string, MC_EFF_DT date, MC_CNTRCT_END_DT date"
                          ).createOrReplaceTempView("base_pl_2026")
    acr = ", ".join(f"cast(null as string) as ACRDTN_ORG{s}_{i:02d}"
                    for s in ("", "_ACHVMT_DT", "_END_DT") for i in range(1, 6))
    spark.sql(f"create or replace temporary view Accreditation_Array as "
              f"select SUBMTG_STATE_CD, MC_PLAN_ID, {acr} from base_pl_2026 where false")
    spark.sql("create or replace temporary view selected_cntrct_dt as select SUBMTG_STATE_CD, "
              "MC_PLAN_ID, 'B' as cont_rank, cast(null as date) as new_beginning from base_pl_2026 where false")

    _, stmts = plan()
    for name in ("TaxId0", "TaxId1", "TaxId_Array", "base_2026"):
        spark.sql(view(stmts, name).replace("stub_schema.taf_mcp", "mda1567_taf_mcp"))
    frame = spark.sql("select * from base_2026")
    out = {(r.SUBMTG_STATE_CD, r.MC_PLAN_ID): r.asDict() for r in frame.collect()}
    yield {"rows": out, "columns": frame.columns, "dtypes": dict(frame.dtypes)}
    for v in ("mda1567_taf_mcp", "max_run_id_MCP_2026", "base_pl_2026", "Accreditation_Array",
              "selected_cntrct_dt", "TaxId0", "TaxId1", "TaxId_Array", "base_2026"):
        spark.catalog.dropTempView(v)


def slots(row):
    return [(row[f"MC_PLAN_OTHR_ID_TYPE_0{i}"], row[f"MC_PLAN_OTHR_ID_0{i}"]) for i in (1, 2, 3)]


EMPTY = [(None, None)] * 3


def test_one_row_per_plan(result):
    assert len(result["rows"]) == len(BASE_PLANS)


def test_new_columns_are_strings(result):
    assert all(result["dtypes"][c] == "string" for c in TAX_ID_COLS)


def test_pairs_sorted_by_type(result):
    assert slots(result["rows"][("01", "TWO")]) == [("01", "F-100"), ("02", "S-200"), (None, None)]


def test_repeated_pair_kept_once(result):
    assert slots(result["rows"][("01", "REPEAT")]) == [("01", "F-1"), (None, None), (None, None)]


def test_only_first_three_pairs_kept(result):
    assert slots(result["rows"][("01", "FOUR")]) == [("01", "F-A"), ("01", "F-B"), ("02", "S-A")]


def test_same_type_new_id_both_kept(result):
    assert slots(result["rows"][("01", "SAMETYPE")]) == [("01", "F-NEW"), ("01", "F-OLD"), (None, None)]


def test_missing_type_sorts_last(result):
    assert slots(result["rows"][("01", "NULLTYPE")]) == [("02", "S-1"), (None, "X-1"), (None, None)]


def test_type_without_id_kept(result):
    assert slots(result["rows"][("01", "NULLID")]) == [("01", None), (None, None), (None, None)]


def test_all_null_months_give_empty_slots(result):
    assert slots(result["rows"][("01", "NONE")]) == EMPTY


def test_plan_without_identifiers_kept_with_empty_slots(result):
    assert slots(result["rows"][("01", "NOMCP")]) == EMPTY


def test_states_not_mixed(result):
    assert slots(result["rows"][("01", "STATEKEY")])[0] == ("01", "F-ST01")
    assert slots(result["rows"][("02", "STATEKEY")])[0] == ("02", "S-ST02")


def test_records_outside_selected_monthly_runs_ignored(result):
    assert slots(result["rows"][("01", "OLDRUN")]) == EMPTY


def test_columns_exist_in_v10_target(spark):
    try:
        target = {f.name.upper(): f.dataType.simpleString() for f in spark.table(TARGET_TABLE).schema}
    except Exception as exc:  # table only exists in the VAL workspace
        pytest.skip(f"{TARGET_TABLE} not available: {exc.__class__.__name__}")
    missing = [c for c in BASE(RecordingRunner()).basecols if c.upper() not in target]
    assert missing == []
    assert all(target[c] == "string" for c in TAX_ID_COLS)
