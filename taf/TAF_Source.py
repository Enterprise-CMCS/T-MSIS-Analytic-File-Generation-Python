"""
Resolve where TAF reads T-MSIS input data from.

The run_environment parameter selects the catalog for T-MSIS input tables.
It does not change where TAF output is written (that is da_schema).

    run_environment = None / ""  -> same as "prod" (unchanged behavior)
    run_environment = "prod"     -> the production source each read used before this parameter existed:
                                     PROD_ELIGIBILITY_CATALOG for BSF, DE and the shared eligibility
                                     file-header reads; RUN_ENVIRONMENT_CATALOGS["prod"] for the rest
    run_environment = "prod_dc"  -> dc_prod_data_sources_catalog for every runner including BSF and DE
                                     (community engagement data is not available in that catalog)
    run_environment = "val"      -> "dc_val_data_sources_catalog.tmsis" for every read
    run_environment = "synth"    -> "<synth catalog>.tmsis" for every read
"""
import re

# prod:  production T-MSIS data
# val:   VAL T-MSIS data (dc_val_data_sources_catalog; full tmsis schema, incl. community engagement)
# synth: synthetic T-MSIS data; note tmsis_clm_dx_ip/lt/rx are absent so IP, LT and RX
#        file types cannot run against this catalog
RUN_ENVIRONMENT_CATALOGS = {
    "prod": "dc_prod_data_sources_catalog",
    "prod_dc": "dc_prod_data_sources_catalog",
    "val": "dc_val_data_sources_catalog",
    "synth": "dc_val_taf_synth_catalog",
}

# Production eligibility source. Before run_environment existed, BSF (taf/BSF/ELG.py), DE (DE_Runner)
# and the shared eligibility file-header reads (TAF_Runner.fetch_combined_list / ssn_ind) read prod
# T-MSIS data from this catalog, while every other file type read RUN_ENVIRONMENT_CATALOGS["prod"].
# "prod" and the default keep that split so existing jobs read exactly what they read before.
PROD_ELIGIBILITY_CATALOG = "dc_val_tmsis_pyspark_catalog"

TMSIS_SCHEMA_NAME = "tmsis"

# Used when run_environment is not supplied: same as prod (the behavior before this parameter existed)
DEFAULT_TMSIS_SCHEMA = f"{RUN_ENVIRONMENT_CATALOGS['prod']}.{TMSIS_SCHEMA_NAME}"
DEFAULT_ELIGIBILITY_TMSIS_SCHEMA = f"{PROD_ELIGIBILITY_CATALOG}.{TMSIS_SCHEMA_NAME}"

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def resolve_run_environment(run_environment=None):
    """Return the normalized run_environment ('prod'/'val'/'synth'), or None when not supplied."""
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


def is_prod_dc(run_environment=None):
    """Return True when run_environment is 'prod_dc' (routes all runners to dc_prod_data_sources_catalog)."""
    return resolve_run_environment(run_environment) == "prod_dc"


def resolve_tmsis_schema(run_environment=None, prod_catalog=None):
    """
    Return the '<catalog>.<schema>' prefix used to read T-MSIS input tables.

    prod_catalog: the catalog this read used in production before run_environment existed.
        Applies when run_environment is empty or 'prod'. None means RUN_ENVIRONMENT_CATALOGS['prod'].
    """
    env = resolve_run_environment(run_environment)
    if env == "prod_dc":
        # prod_dc bypasses per-runner prod catalogs and routes everything to dc_prod_data_sources_catalog
        catalog = RUN_ENVIRONMENT_CATALOGS["prod"]
    elif env is None or env == "prod":
        catalog = prod_catalog or RUN_ENVIRONMENT_CATALOGS["prod"]
    else:
        catalog = RUN_ENVIRONMENT_CATALOGS[env]
    if not _IDENTIFIER.match(catalog):
        raise ValueError(f"Configured catalog '{catalog}' for run_environment '{env}' is not a valid identifier.")
    return f"{catalog}.{TMSIS_SCHEMA_NAME}"
