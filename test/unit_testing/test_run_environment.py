"""
Unit tests for the run_environment parameter (selects the catalog TAF reads T-MSIS input from).

Pure unit tests: no Spark session or data access is needed. The one Spark call made while
constructing a runner (TAF_Metadata.getFormatsForValidationAndRecode) is stubbed out.

Run from the repo root:  pytest -m unit
"""
import importlib
import inspect
import os
import re
import sys
import zipfile

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

# Make sure the repo's taf package is tested, not an installed taf wheel
sys.path.insert(0, REPO_ROOT)
for _name in [m for m in sys.modules if m == "taf" or m.startswith("taf.")]:
    del sys.modules[_name]

from taf import TAF_Source  # noqa: E402
from taf.TAF_Metadata import TAF_Metadata  # noqa: E402
from taf.TAF_Source import (  # noqa: E402
    DEFAULT_ELIGIBILITY_TMSIS_SCHEMA,
    DEFAULT_TMSIS_SCHEMA,
    PROD_ELIGIBILITY_CATALOG,
    RUN_ENVIRONMENT_CATALOGS,
    resolve_run_environment,
    resolve_tmsis_schema,
)

RUNNERS = {
    "APL": "taf.APL.APL_Runner",
    "APR": "taf.APR.APR_Runner",
    "BSF": "taf.BSF.BSF_Runner",
    "DE": "taf.DE.DE_Runner",
    "FTX": "taf.FTX.FTX_Runner",
    "IP": "taf.IP.IP_Runner",
    "LT": "taf.LT.LT_Runner",
    "MCP": "taf.MCP.MCP_Runner",
    "OT": "taf.OT.OT_Runner",
    "PRV": "taf.PRV.PRV_Runner",
    "RX": "taf.RX.RX_Runner",
    "UP": "taf.UP.UP_Runner",
}

# Positional arguments accepted by every runner before this change
LEGACY_ARGS = ("taf_python", "2022-02-28", "'05'", "'4863'", 99999, "P1")

EXPECTED_SCHEMA = {
    None: "dc_prod_data_sources_catalog.tmsis",
    "prod": "dc_prod_data_sources_catalog.tmsis",
    "val": "dc_val_data_sources_catalog.tmsis",
    "synth": "dc_val_taf_synth_catalog.tmsis",
    "pyspark": "dc_val_tmsis_pyspark_catalog.tmsis",
}

# Catalog each runner read prod T-MSIS data from in the taf-10.0 wheel before run_environment existed
# (hardcoded there: BSF in taf/BSF/ELG.py, DE in DE_Runner; the claims, MCP and PRV runners elsewhere).
# APL, APR and UP read no T-MSIS tables directly.
# Verified against the taf-9.0, 9.1 and 10.0 wheels: every runner, BSF and DE included, read prod.
LEGACY_WHEEL = "/Volumes/dc_val_data_sources_catalog/taf_python/taf_package_volume_val/taf-10.0-py3-none-any.whl"
LEGACY_PROD_CATALOG = {
    "BSF": "dc_prod_data_sources_catalog",
    "DE": "dc_prod_data_sources_catalog",
    "FTX": "dc_prod_data_sources_catalog",
    "IP": "dc_prod_data_sources_catalog",
    "LT": "dc_prod_data_sources_catalog",
    "MCP": "dc_prod_data_sources_catalog",
    "OT": "dc_prod_data_sources_catalog",
    "PRV": "dc_prod_data_sources_catalog",
    "RX": "dc_prod_data_sources_catalog",
}

# The shared eligibility file-header reads (TAF_Runner.fetch_combined_list / ssn_ind) used this catalog
LEGACY_ELIG_CATALOG = "dc_prod_data_sources_catalog"


def expected_schema(file_type, env_key):
    """Expected TMSIS_SCHEMA for a runner: only blank keeps the runner's legacy catalog."""
    if env_key is None:
        return f"{LEGACY_PROD_CATALOG.get(file_type, 'dc_prod_data_sources_catalog')}.tmsis"
    return EXPECTED_SCHEMA[env_key]


def is_bsf_de_legacy_split(env_key):
    """True when BSF/DE route differently from other runners (only for blank/default)."""
    return env_key is None


def expected_elig_schema(env_key):
    """Expected TMSIS_ELIG_SCHEMA (shared eligibility header reads) for any runner."""
    if env_key is None:
        return f"{LEGACY_ELIG_CATALOG}.tmsis"
    return EXPECTED_SCHEMA[env_key]  # prod/val/synth -> their catalog


def runner_class(file_type):
    module = importlib.import_module(RUNNERS[file_type])
    return getattr(module, f"{file_type}_Runner")


@pytest.fixture(autouse=True)
def no_spark_metadata(monkeypatch):
    """Runner construction calls Spark once to build format views; not needed for these tests."""
    monkeypatch.setattr(TAF_Metadata, "getFormatsForValidationAndRecode", staticmethod(lambda: None))


def test_taf_package_is_repo_source():
    import taf
    assert os.path.abspath(taf.__file__).startswith(REPO_ROOT)


# ---------------------------------------------------------------- TAF_Source

def test_default_matches_previous_hardcoded_source():
    assert DEFAULT_TMSIS_SCHEMA == "dc_prod_data_sources_catalog.tmsis"


def test_catalog_map():
    assert RUN_ENVIRONMENT_CATALOGS == {
        "prod": "dc_prod_data_sources_catalog",
        "val": "dc_val_data_sources_catalog",
        "synth": "dc_val_taf_synth_catalog",
        "pyspark": "dc_val_tmsis_pyspark_catalog",
    }


def test_blank_and_prod_resolve_identically_without_prod_catalog():
    assert resolve_tmsis_schema(None) == resolve_tmsis_schema("prod") == "dc_prod_data_sources_catalog.tmsis"


def test_blank_respects_prod_catalog_but_prod_ignores_it():
    """blank uses the prod_catalog arg; 'prod' always routes to dc_prod_data_sources_catalog."""
    assert resolve_tmsis_schema(None, PROD_ELIGIBILITY_CATALOG) == "dc_prod_data_sources_catalog.tmsis"
    assert resolve_tmsis_schema("prod", PROD_ELIGIBILITY_CATALOG) == "dc_prod_data_sources_catalog.tmsis"
    assert resolve_tmsis_schema(None, "dc_val_tmsis_pyspark_catalog") == "dc_val_tmsis_pyspark_catalog.tmsis"
    assert resolve_tmsis_schema("prod", "dc_val_tmsis_pyspark_catalog") == "dc_prod_data_sources_catalog.tmsis"


def test_eligibility_catalog_matches_legacy_source():
    assert PROD_ELIGIBILITY_CATALOG == LEGACY_ELIG_CATALOG == RUN_ENVIRONMENT_CATALOGS["prod"]
    assert DEFAULT_ELIGIBILITY_TMSIS_SCHEMA == "dc_prod_data_sources_catalog.tmsis"


@pytest.mark.parametrize("path,expected_catalog", [
    ("taf/BSF/ELG.py", LEGACY_PROD_CATALOG["BSF"]),
    ("taf/DE/DE_Runner.py", LEGACY_PROD_CATALOG["DE"]),
    ("taf/TAF_Runner.py", LEGACY_ELIG_CATALOG),
])
def test_legacy_catalogs_match_taf_10_wheel(path, expected_catalog):
    """The legacy expectations above must match what the pre-MDA-3053 taf-10.0 wheel actually hardcoded."""
    if not os.path.exists(LEGACY_WHEEL):
        pytest.skip(f"legacy wheel not reachable: {LEGACY_WHEEL}")
    with zipfile.ZipFile(LEGACY_WHEEL) as z:
        text = z.read(path).decode("utf-8")
    # case-insensitive: the legacy DE_Runner writes "dc_prod_data_sources_catalog.TMSIS"
    catalogs = {c.lower() for c in re.findall(r"\b(dc_[a-z0-9_]+_catalog)\.tmsis\b", text, re.IGNORECASE)}
    assert catalogs == {expected_catalog}, f"{path} in legacy wheel reads {catalogs}"


@pytest.mark.parametrize("env", [None, ""])
def test_prod_catalog_applies_to_blank_only(env):
    """prod_catalog is only respected when run_environment is blank."""
    assert resolve_tmsis_schema(env, "dc_val_tmsis_pyspark_catalog") == "dc_val_tmsis_pyspark_catalog.tmsis"


@pytest.mark.parametrize("env", ["prod", "PROD"])
def test_prod_catalog_ignored_for_prod(env):
    """prod always routes to dc_prod_data_sources_catalog, ignoring prod_catalog."""
    assert resolve_tmsis_schema(env, "dc_val_tmsis_pyspark_catalog") == "dc_prod_data_sources_catalog.tmsis"


@pytest.mark.parametrize("env", ["val", "synth", "pyspark"])
def test_prod_catalog_ignored_for_val_and_synth(env):
    assert resolve_tmsis_schema(env, "dc_val_tmsis_pyspark_catalog") == EXPECTED_SCHEMA[env]


def test_bad_prod_catalog_raises():
    with pytest.raises(ValueError, match="not a valid identifier"):
        resolve_tmsis_schema(None, "bad-catalog; select 1")


@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_value_means_default(value):
    assert resolve_run_environment(value) is None
    assert resolve_tmsis_schema(value) == DEFAULT_TMSIS_SCHEMA


@pytest.mark.parametrize("value,expected", [
    ("prod", "prod"), ("PROD", "prod"), (" Prod ", "prod"),
    ("val", "val"), ("VAL", "val"), (" Val\n", "val"),
    ("synth", "synth"), ("SYNTH", "synth"), (" Synth ", "synth"),
    ("pyspark", "pyspark"), ("PYSPARK", "pyspark"), (" Pyspark ", "pyspark"),
])
def test_value_is_normalized(value, expected):
    assert resolve_run_environment(value) == expected


@pytest.mark.parametrize("value", ["dev", "production", "validation", "prod;drop", "dc_prod_data_sources_catalog", "synthetic", "prod_dc", 1])
def test_invalid_value_raises(value):
    with pytest.raises(ValueError, match="Invalid run_environment"):
        resolve_run_environment(value)


# ---------------------------------------------------------------- prod

def test_prod_routes_all_runners_to_prod_data_sources():
    """prod must route every runner including BSF and DE to dc_prod_data_sources_catalog."""
    for file_type in sorted(RUNNERS):
        runner = runner_class(file_type)(*LEGACY_ARGS, 0, run_environment="prod")
        assert runner.TMSIS_SCHEMA == "dc_prod_data_sources_catalog.tmsis", (
            f"{file_type}: expected dc_prod_data_sources_catalog.tmsis, got {runner.TMSIS_SCHEMA}"
        )
        assert runner.TMSIS_ELIG_SCHEMA == "dc_prod_data_sources_catalog.tmsis", (
            f"{file_type}: expected dc_prod_data_sources_catalog.tmsis ELIG, got {runner.TMSIS_ELIG_SCHEMA}"
        )


def test_prod_matches_blank_for_bsf_and_de():
    """blank and prod both read dc_prod_data_sources_catalog for BSF and DE (no legacy split)."""
    for file_type in ("BSF", "DE"):
        blank_runner = runner_class(file_type)(*LEGACY_ARGS, 0)
        prod_runner = runner_class(file_type)(*LEGACY_ARGS, 0, run_environment="prod")
        assert blank_runner.TMSIS_SCHEMA == "dc_prod_data_sources_catalog.tmsis"
        assert blank_runner.TMSIS_ELIG_SCHEMA == "dc_prod_data_sources_catalog.tmsis"
        assert prod_runner.TMSIS_SCHEMA == "dc_prod_data_sources_catalog.tmsis"


def test_pyspark_routes_all_runners_to_pyspark_catalog():
    """pyspark must route every runner to dc_val_tmsis_pyspark_catalog."""
    for file_type in sorted(RUNNERS):
        runner = runner_class(file_type)(*LEGACY_ARGS, 0, run_environment="pyspark")
        assert runner.TMSIS_SCHEMA == "dc_val_tmsis_pyspark_catalog.tmsis", (
            f"{file_type}: expected dc_val_tmsis_pyspark_catalog.tmsis, got {runner.TMSIS_SCHEMA}"
        )
        assert runner.TMSIS_ELIG_SCHEMA == "dc_val_tmsis_pyspark_catalog.tmsis", (
            f"{file_type}: ELIG expected dc_val_tmsis_pyspark_catalog.tmsis, got {runner.TMSIS_ELIG_SCHEMA}"
        )


@pytest.mark.parametrize("env", [None, "prod", "val", "synth", "pyspark"])
def test_resolve_tmsis_schema(env):
    assert resolve_tmsis_schema(env) == EXPECTED_SCHEMA[env]


def test_bad_configured_catalog_raises(monkeypatch):
    monkeypatch.setitem(TAF_Source.RUN_ENVIRONMENT_CATALOGS, "val", "bad-catalog; select 1")
    with pytest.raises(ValueError, match="not a valid identifier"):
        resolve_tmsis_schema("val")


# ---------------------------------------------------------------- runners

@pytest.mark.parametrize("file_type", sorted(RUNNERS))
def test_runner_signature_has_optional_run_environment(file_type):
    params = inspect.signature(runner_class(file_type).__init__).parameters
    assert list(params)[-1] == "run_environment"
    assert params["run_environment"].default is None


@pytest.mark.parametrize("env", [None, "", "prod", "val", "VAL", "synth", "SYNTH", "pyspark", "PYSPARK"])
@pytest.mark.parametrize("file_type", sorted(RUNNERS))
def test_runner_sets_tmsis_schema(file_type, env):
    runner = runner_class(file_type)(*LEGACY_ARGS, 0, run_environment=env)
    key = resolve_run_environment(env)
    assert runner.RUN_ENVIRONMENT == key
    assert runner.TMSIS_SCHEMA == expected_schema(file_type, key)
    assert runner.TMSIS_ELIG_SCHEMA == expected_elig_schema(key)
    assert runner.DA_SCHEMA == "taf_python"  # output location is unaffected


@pytest.mark.parametrize("file_type", sorted(RUNNERS))
def test_runner_legacy_positional_call_unchanged(file_type):
    runner = runner_class(file_type)(*LEGACY_ARGS)
    assert runner.TMSIS_SCHEMA == expected_schema(file_type, None)
    assert runner.TMSIS_ELIG_SCHEMA == f"{LEGACY_ELIG_CATALOG}.tmsis"


@pytest.mark.parametrize("file_type", sorted(LEGACY_PROD_CATALOG))
def test_default_reads_same_catalog_as_legacy_wheel(file_type):
    """Blank run_environment must read exactly the catalog the pre-MDA-3053 wheel read."""
    runner = runner_class(file_type)(*LEGACY_ARGS)
    assert runner.TMSIS_SCHEMA.split(".")[0] == LEGACY_PROD_CATALOG[file_type]


@pytest.mark.parametrize("file_type", sorted(RUNNERS))
def test_runner_rejects_invalid_run_environment(file_type):
    with pytest.raises(ValueError, match="Invalid run_environment"):
        runner_class(file_type)(*LEGACY_ARGS, run_environment="dev")


@pytest.mark.parametrize("env", [None, "prod", "val", "synth", "pyspark"])
def test_ssn_ind_reads_selected_catalog(env):
    sql = runner_class("BSF")(*LEGACY_ARGS, run_environment=env).ssn_ind()
    assert f"from {expected_elig_schema(env)}.tmsis_fhdr_rec_elgblty" in sql


@pytest.mark.parametrize("env", [None, "prod", "val", "synth", "pyspark"])
def test_fetch_combined_list_reads_selected_catalog(env, monkeypatch):
    captured = []

    class FakeSpark:
        def sql(self, query):
            captured.append(query)

            class Result:
                class rdd:
                    @staticmethod
                    def map(fn):
                        return []
            return Result()

    from pyspark.sql import SparkSession
    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: FakeSpark()))
    runner_class("BSF")(*LEGACY_ARGS, run_environment=env).fetch_combined_list()
    assert len(captured) == 1
    assert f"{expected_elig_schema(env)}.tmsis_fhdr_rec_elgblty" in captured[0]


# ---------------------------------------------------------------- source guards

def _taf_sources():
    for dirpath, _, files in os.walk(os.path.join(REPO_ROOT, "taf")):
        for f in files:
            if f.endswith(".py"):
                path = os.path.join(dirpath, f)
                with open(path) as fh:
                    yield os.path.relpath(path, REPO_ROOT), fh.read()


def test_no_hardcoded_source_catalog_outside_taf_source():
    """T-MSIS source catalogs must only be named in taf/TAF_Source.py."""
    catalogs = [DEFAULT_TMSIS_SCHEMA.split(".")[0], PROD_ELIGIBILITY_CATALOG, *RUN_ENVIRONMENT_CATALOGS.values()]
    offenders = [
        f"{path}:{i}"
        for path, text in _taf_sources() if not path.endswith("TAF_Source.py")
        for i, line in enumerate(text.splitlines(), 1)
        if not line.strip().startswith("#") and any(c in line.lower() for c in catalogs)
    ]
    assert offenders == []


def test_no_bare_tmsis_table_references():
    """No SQL reads 'tmsis.<table>' without a catalog (it would depend on the cluster default catalog)."""
    pattern = re.compile(r"(?:\bfrom|\bjoin|[\"'])\s*tmsis\.\w", re.IGNORECASE)
    offenders = [
        f"{path}:{i}"
        for path, text in _taf_sources()
        for i, line in enumerate(text.splitlines(), 1)
        if not line.strip().startswith("#") and pattern.search(line)
    ]
    assert offenders == []


@pytest.mark.parametrize("file_type", ["FTX", "IP", "LT", "OT", "RX"])
def test_runner_init_uses_resolved_schema(file_type):
    """These runners pass TMSIS_SCHEMA to their segment extractors from init()."""
    source = inspect.getsource(runner_class(file_type).init)
    assert "TMSIS_SCHEMA = self.TMSIS_SCHEMA" in source


@pytest.mark.parametrize("path,owner,count", [
    ("taf/BSF/ELG.py", "bsf", 2),
    ("taf/PRV/PRV03.py", "prv", 4),
    *[(f"taf/MCP/MCP0{n}.py", "mcp", 1) for n in range(1, 8)],
    *[(f"taf/PRV/PRV{n:02d}.py", "prv", 1) for n in (1, 2, 4, 5, 6, 7, 8, 9, 10)],
])
def test_segment_reads_use_runner_schema(path, owner, count):
    with open(os.path.join(REPO_ROOT, path)) as fh:
        text = fh.read()
    assert text.count(f"{{self.{owner}.TMSIS_SCHEMA}}.") == count
