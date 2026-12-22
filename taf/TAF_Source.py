"""
Resolve where TAF reads T-MSIS input data from.

The run_environment parameter selects the catalog for T-MSIS input tables.
It does not change where TAF output is written (that is da_schema).

    run_environment = None / ""  -> legacy behavior: dc_prod_data_sources_catalog for every runner,
                                     including BSF, DE and the shared eligibility file-header reads
                                     (what the taf-9.0, 9.1 and 10.0 wheels hardcoded).
    run_environment = "prod"     -> dc_prod_data_sources_catalog for every runner (same as blank).
                                     Note: not yet confirmed that TMSIS_CMNTY_ENGGMT_INFO exists in
                                     dc_prod_data_sources_catalog; confirm before running BSF
                                     with blank or prod.
    run_environment = "val"      -> "dc_val_data_sources_catalog.tmsis" for every read.
                                     Note: TMSIS_CMNTY_ENGGMT_INFO is absent from this catalog;
                                     BSF will fail.
    run_environment = "synth"    -> "<synth catalog>.tmsis" for every read
    run_environment = "pyspark"  -> "dc_val_tmsis_pyspark_catalog.tmsis" for every read.
                                     Has TMSIS_CMNTY_ENGGMT_INFO. Must be selected explicitly;
                                     blank never routes here.
"""
import re

# prod:    production T-MSIS data (routes all runners including BSF and DE)
# val:     VAL T-MSIS data; TMSIS_CMNTY_ENGGMT_INFO is absent — BSF will fail
# synth:   synthetic T-MSIS data; note tmsis_clm_dx_ip/lt/rx are absent so IP, LT and RX
#          file types cannot run against this catalog
# pyspark: VAL pyspark T-MSIS catalog; has TMSIS_CMNTY_ENGGMT_INFO (explicit selection only)
RUN_ENVIRONMENT_CATALOGS = {
    "prod": "dc_prod_data_sources_catalog",
    "val": "dc_val_data_sources_catalog",
    "synth": "dc_val_taf_synth_catalog",
    "pyspark": "dc_val_tmsis_pyspark_catalog",
}

# Legacy eligibility source used by BSF (taf/BSF/ELG.py), DE (DE_Runner) and the shared eligibility
# file-header reads (TAF_Runner.fetch_combined_list / ssn_ind) when run_environment is blank.
# The taf-9.0, 9.1 and 10.0 wheels hardcoded dc_prod_data_sources_catalog.tmsis for these reads,
# the same catalog every other runner used, so there is no BSF/DE split: blank reads prod for all.
PROD_ELIGIBILITY_CATALOG = RUN_ENVIRONMENT_CATALOGS["prod"]

TMSIS_SCHEMA_NAME = "tmsis"

# Used when run_environment is not supplied: same as prod (the behavior before this parameter existed)
DEFAULT_TMSIS_SCHEMA = f"{RUN_ENVIRONMENT_CATALOGS['prod']}.{TMSIS_SCHEMA_NAME}"
DEFAULT_ELIGIBILITY_TMSIS_SCHEMA = f"{PROD_ELIGIBILITY_CATALOG}.{TMSIS_SCHEMA_NAME}"

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def resolve_run_environment(run_environment=None):
    """Return the normalized run_environment ('prod'/'val'/'synth'/'pyspark'), or None when not supplied."""
    if run_environment is None:
        return None
    env = str(run_environment).strip().lower()
    if env == "":
        return None
    if env not in RUN_ENVIRONMENT_CATALOGS:
        raise ValueError(
            f"Invalid run_environment '{run_environment}'. "
            f"Must be one of: {sorted(RUN_ENVIRONMENT_CATALOGS)} (or empty for the default)."
        )
    return env


def resolve_tmsis_schema(run_environment=None, prod_catalog=None):
    """
    Return the '<catalog>.<schema>' prefix used to read T-MSIS input tables.

    prod_catalog: the catalog this read used in production before run_environment existed.
        Only applies when run_environment is empty/None (preserves legacy per-runner behavior).
        'prod' always routes to RUN_ENVIRONMENT_CATALOGS['prod'] regardless of prod_catalog.
    """
    env = resolve_run_environment(run_environment)
    if env is None:
        # blank: preserve legacy per-runner catalog
        catalog = prod_catalog or RUN_ENVIRONMENT_CATALOGS["prod"]
    else:
        # prod/val/synth/pyspark: route everything to the same catalog; prod_catalog is ignored
        catalog = RUN_ENVIRONMENT_CATALOGS[env]
    if not _IDENTIFIER.match(catalog):
        raise ValueError(f"Configured catalog '{catalog}' for run_environment '{env}' is not a valid identifier.")
    return f"{catalog}.{TMSIS_SCHEMA_NAME}"
