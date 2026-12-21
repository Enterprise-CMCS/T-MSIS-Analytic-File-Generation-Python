import ast
import re

from taf.TAF_Runner import TAF_Runner
from taf.TAF_Source import PROD_ELIGIBILITY_CATALOG


class DE_Runner(TAF_Runner):
    """
    The TAF-specific module contains executable statements as well as function definitions to
    generate and execute SQL to produce individual segment as well as final output.
    These statements are intended to initialize the module.
    """

    PERFORMANCE = 11

    # DE read prod T-MSIS data from this catalog before run_environment existed
    PROD_TMSIS_CATALOG = PROD_ELIGIBILITY_CATALOG

    def __init__(self,
                 da_schema: str,
                 reporting_period: str,
                 state_code: str,
                 run_id: str,
                 job_id: int,
                 file_version: str,
                 run_stats_only: int = 0,
                 run_environment: str = None):
        super().__init__(da_schema,
                         reporting_period,
                         state_code,
                         run_id,
                         job_id,
                         file_version,
                         run_stats_only,
                         run_environment=run_environment)

        self.run_stats_only = self.__forceBool__(run_stats_only)

        # Keep the multiple-state rule local to ADE. The shared TAF_Runner
        # still applies its existing logic to monthly and other TAF job types.
        # Parse the widget strings into lists so we can count the selected states
        # and validate that state-specific ADE runs have matching run IDs.
        self.ade_state_codes = self._parse_parameter_list(state_code, "state_code")
        self.ade_run_ids = self._parse_parameter_list(run_id, "run_id")
        self._configure_ade_execution_scope()

        #  - REPORTING_PERIOD: Date value from which we will take the last 4 characters to determine year
    #                      (read from job control table)
    #  - YEAR: Year of annual file (created from REPORTING_PERIOD)
    #  - RUNDATE: Date of run
    #  - VERSION: Version, in format of P1, P2, F1, F2, etc.. through P9/F9 (read from job control table)
    #  - DA_RUN_ID: sequential run ID, increments by 1 for each run of the monthly/annual TAF (read from
    #               job control table)
    #  - ROWCOUNT: # of records in the final tables, which will be assigned after the creation of
    #              each table and then inserted into the metadata table
    #  - TMSIS_SCHEMA: TMSIS schema (e.g. dev, val, prod) in which the program is being run, assigned
    #                  in the tmsis_config_macro above
    #  - DA_SCHEMA: Data Analytic schema (e.g. dev, val, prod) in which the program is being run, assigned
    #               in the da_config_macro above
    #  - PYEAR: Prior years (all years from 2014 to current year minus 1)
    #  - GETPRIOR: Indicator for whether there are ANY records in the prior yeara to do prior year lookback.
    #              If yes, set = 1 and look to prior yeara to get demographic information if current year
    #              is missing for each enrollee/demographic column. This will be determined with the macro
    #              count_prior_year
    #  - NMCSLOTS: # of monthly slots for MC IDs/types (currently 16, set below)
    #  - NWAIVSLOTS: # of waiver slots for waiver IDs/types (currently 10, set below)
    #  - MONTHSB: List of months backwards from December to January (to loop through when needed)

        self.YEAR = self.reporting_period.year
        self.st_fil_type: str = 'DE'
        self.fil_typ = "DE"
        self.fileseg = "de"
        self.LFIL_TYP = self.fil_typ.lower()
        self.main_id = "MC_PLAN_ID"

        self.NMCSLOTS: int = 16
        self.NWAIVSLOTS: int = 10
        self.MONTHSB = ["12", "11", "10", "09", "08", "07", "06", "05", "04", "03", "02", "01"]
        self.RUNDATE = ""
        # self.VERSION: int = 0
        # self.DA_RUN_ID: int = run_id
        self.ROWCOUNT: int = 0
        # TMSIS_SCHEMA is set by TAF_Runner from run_environment
        self.GETPRIOR: int = 1
        self.PYEAR = self.YEAR - 1
        self.PYEAR2 = self.YEAR - 2
        self.FYEAR = self.YEAR + 1
        self.PYEARS = []

    @staticmethod
    def _parse_parameter_list(value, parameter_name):
        # Databricks widgets can pass a single value or a comma-separated
        # collection. Normalize either form into a list for consistent handling.
        if value is None:
            return []

        raw_value = str(value).strip()
        if not raw_value:
            return []

        try:
            # Safely parse quoted values and tuple/list representations without
            # using eval() on a widget parameter.
            parsed_value = ast.literal_eval(raw_value)
        except (ValueError, SyntaxError):
            # Fall back to splitting plain comma-separated widget input, such as
            # 40,66, where the values are not wrapped in a tuple or list.
            cleaned_value = raw_value.strip().strip("()[]")
            parsed_value = [
                item.strip().strip("\\\"' ")
                for item in cleaned_value.split(",")
                if item.strip().strip("\\\"' ")
            ]

        # A scalar widget value becomes a one-item list; collections are
        # converted directly. Keep values as strings because state codes can
        # contain leading zeroes.
        if isinstance(parsed_value, (tuple, list, set)):
            values = list(parsed_value)
        else:
            values = [parsed_value]

        return [
            str(item).strip().strip("\\\"' ")
            for item in values
            if item is not None and str(item).strip().strip("\\\"' ")
        ]

    def _configure_ade_execution_scope(self):
        # The ADE acceptance rule is count-based: 1-53 selected states means
        # state-specific execution; 54 or more means a national execution.
        # This avoids treating a multi-state string as national just because
        # the text representation is longer than four characters.
        state_count = len(self.ade_state_codes)
        self.national_run = 1 if state_count >= 54 else 0

        # For state-specific runs, validate both the state-code format and the
        # one-to-one positional relationship between state codes and run IDs.
        if 1 <= state_count <= 53:
            invalid_states = [
                state for state in self.ade_state_codes
                if not re.fullmatch(r"\d{2}", state)
            ]
            if invalid_states:
                raise ValueError(
                    "ADE state-specific execution requires two-digit state "
                    f"codes. Invalid value(s): {invalid_states}"
                )

            if len(self.ade_run_ids) != state_count:
                raise ValueError(
                    "ADE state-specific execution requires exactly one run ID "
                    "for each state code. "
                    f"Received {state_count} state code(s) and "
                    f"{len(self.ade_run_ids)} run ID(s)."
                )

    def _ade_state_filter_sql(self):
        # National runs must not be restricted to a subset of states. For
        # state-specific ADE runs, build a SQL predicate from the selected
        # state codes so source metadata is limited to those states.
        if self.national_run or not self.ade_state_codes:
            return ""
        state_values = ", ".join(f"'{state}'" for state in self.ade_state_codes)
        return f"b.submtg_state_cd IN ({state_values})"

    def init(self):
        """
        Import, create, and build out each segment for a given file type.
        At this point, a dictionary has been created for each file segment containing
        SQL queries that will be sequential executed by the run definition to produce output.
        """

        from taf.DE.DE0001BASE import DE0001BASE
        from taf.DE.DE0002 import DE0002
        from taf.DE.DE0003 import DE0003
        from taf.DE.DE0005 import DE0005
        from taf.DE.DE0006 import DE0006
        from taf.DE.DE0007 import DE0007
        from taf.DE.DE0008 import DE0008
        from taf.DE.DE0009 import DE0009

        self.determine_max_run_ids()

        # ----------------------------------
        # BASE gets called last despite 0001
        # 0004 does not exist
        # ----------------------------------
        DE0002(self).create()
        DE0003(self).create()
        DE0005(self).create()
        DE0006(self).create()
        DE0007(self).create()
        DE0008(self).create()
        DE0009(self).create()
        DE0001BASE(self).create()

    def determine_max_run_ids(self):
        self.create_pyears()
        if self.GETPRIOR == 1:
            for pyear in self.PYEARS:
                self.max_run_id(file="DE", inyear=pyear)

        self.max_run_id(file="BSF", inyear=self.YEAR)
        self.max_run_id(file="IP", inyear=self.YEAR)
        self.max_run_id(file="LT", inyear=self.YEAR)
        self.max_run_id(file="OT", inyear=self.YEAR)
        self.max_run_id(file="RX", inyear=self.YEAR)
        self.max_run_id(file="FTX", inyear=self.YEAR)

    def ST_FILTER(self):
        """
        Use the trim function to remove extraneous space characters from start and end of state names.
        """

        return "and trim(submitting_state) not in ('94','96')"

    def create_pyears(self):
        """
        Function create_pyears to create a list of all prior years (from current year minus 1 to 2014).
        Note for 2014 the list will be empty.
        """

        pyears = []

        for py in range(self.YEAR-1, self.YEAR-3,-1):
            pyears.append(py)

        self.PYEARS.extend(pyears)

    def max_run_id(self, file="", tbl="", inyear=""):
        """
        Function max_run_id to get the highest da_run_id for the given state for each input monthly TAF (DE or claims). This
        table will then be merged back to the monthly TAF to pull all records for that state, month, and da_run_id.
        It is also inserted into the metadata table to keep a record of the state/month DA_RUN_IDs that make up
        each annual run.
        To get the max run ID, must go to the job control table and get the latest national run, and then also
        get the latest state-specific run. Determine the later by state and month and then pull those IDs.

        Function parms:
            inyear=input year, where the default will be set to the current year but it can be changed to all prior years,
                    for when we need to read in demographic information from all prior years
        """

        if not inyear:
            inyear = self.YEAR

        # For NON state-specific runs (where job_parms_text does not include submtg_state_cd in)
        # pull highest da_run_id by time

        z = f"""
            CREATE OR REPLACE TEMPORARY VIEW max_run_id_{file}_{inyear}_nat AS

            SELECT {file}_fil_dt
                ,max(da_run_id) AS da_run_id
            FROM (
                SELECT substring(job_parms_txt, 1, 4) || substring(job_parms_txt, 6, 2) AS {file}_fil_dt
                    ,da_run_id
                FROM {self.DA_SCHEMA}.job_cntl_parms
        """

        if file.casefold() == "ftx":
            z += f"""
                WHERE upper(fil_type) = "{file}"
            """
        else:
            z += f"""
                WHERE upper(substring(fil_type, 2)) = "{file}"
            """

        z += f"""
                    AND sucsfl_ind = true
                    AND substring(job_parms_txt, 1, 4) = "{inyear}"
        """

        z += f"""
                    AND charindex('submtg_state_cd in', regexp_replace(job_parms_txt, '\\\s+', ' ')) = 0
                )

            GROUP BY {file}_fil_dt
        """
        self.prepend(z)

        # For state-specific runs (where job_parms_text includes submtg_state_cd in)
        # pull highest da_run_id by time and state;

        z = f"""
            CREATE OR REPLACE TEMPORARY VIEW max_run_id_{file}_{inyear}_ss AS

            SELECT {file}_fil_dt
                ,submtg_state_cd
                ,max(da_run_id) AS da_run_id
            FROM (
                SELECT substring(job_parms_txt, 1, 4) || substring(job_parms_txt, 6, 2) AS {file}_fil_dt
                    ,regexp_extract(substring(job_parms_txt, 10), '([0-9]{{2}})') AS submtg_state_cd
                    ,da_run_id
                FROM {self.DA_SCHEMA}.job_cntl_parms
        """

        if file.casefold() == "ftx":
            z += f"""
                WHERE upper(fil_type) = "{file}"
            """
        else:
            z += f"""
                WHERE upper(substring(fil_type, 2)) = "{file}"
            """

        z += f"""
                    AND sucsfl_ind = true
                    AND substring(job_parms_txt, 1, 4) = "{inyear}"
        """

        z += f"""
                    AND charindex('submtg_state_cd in', regexp_replace(job_parms_txt, '\\\s+', ' ')) > 0
                )

            GROUP BY {file}_fil_dt
                ,submtg_state_cd
        """
        self.prepend(z)

        # Now join the national and state lists by month - take the national run ID if higher than
        # the state-specific, otherwise take the state-specific
        # Must ALSO stack with the national IDs so they are not lost
        # In outer query, get a list of unique IDs to pull

        z = f"""
            CREATE OR REPLACE TEMPORARY VIEW job_cntl_parms_both_{file}_{inyear} AS

            SELECT DISTINCT {file}_fil_dt
                ,da_run_id
            FROM (
                SELECT coalesce(a.{file}_fil_dt, b.{file}_fil_dt) AS {file}_fil_dt
                    ,CASE
                        WHEN a.da_run_id > b.da_run_id
                            OR b.da_run_id IS NULL
                            THEN a.da_run_id
                        ELSE b.da_run_id
                        END AS da_run_id
                FROM max_run_id_{file}_{inyear}_nat a
                FULL JOIN max_run_id_{file}_{inyear}_ss b ON a.{file}_fil_dt = b.{file}_fil_dt

                UNION ALL

                SELECT {file}_fil_dt
                    ,da_run_id
                FROM max_run_id_{file}_{inyear}_nat
                ) c
        """
        self.prepend(z)

        # Now join to EFTS data to get table of month/state/run IDs to use for data pull
        # Note must then take the highest da_run_id by state/month (if any state-specific runs
        # were identified as being later than a national run)
        # Note for DE only, strip off month from fil_dt

        z = f"""
            CREATE OR REPLACE TEMPORARY VIEW max_run_id_{file}_{inyear} AS

            SELECT
        """

        if file.casefold() == "de":
            z += f"""
                 substring(a.{file}_fil_dt, 1, 4) AS {file}_fil_dt
            """
        else:
            z += f"""
                a.{file}_fil_dt
            """

        z += f"""
                ,b.submtg_state_cd
                ,max(b.da_run_id) AS da_run_id
                ,max(b.fil_cret_dt) AS fil_cret_dt
            FROM job_cntl_parms_both_{file}_{inyear} a
            INNER JOIN (
                SELECT da_run_id
                    ,incldd_state_cd AS submtg_state_cd
                    ,fil_cret_dt
                FROM {self.DA_SCHEMA}.efts_fil_meta
                WHERE incldd_state_cd != 'Missing'
                ) b ON a.da_run_id = b.da_run_id
        """

        # Limit ADE source records to the selected states for state-specific
        # runs. Since max_run_id() is called for current-year monthly sources
        # and prior-year DE lookback sources, the same ADE scope is applied to
        # each of those views. Other runner classes are not affected.
        ade_state_filter = self._ade_state_filter_sql()
        if ade_state_filter:
            z += f"""
                 WHERE {ade_state_filter}
            """

        if self.ST_FILTER().count("ALL"):
            if ade_state_filter:
                z += f"""
                     AND {self.ST_FILTER()}
                """
            else:
                z += f"""
                     WHERE {self.ST_FILTER()}
                """

        z += f"""
            GROUP BY a.{file}_fil_dt
                ,b.submtg_state_cd
        """
        self.prepend(z)

        # Insert into metadata table so we keep track of all monthly DA_RUN_IDs (both DE and claims)
        # that go into each annual UP file

        z = f"""
            INSERT INTO {self.DA_SCHEMA}.TAF_ANN_INP_SRC
            SELECT
                 {self.DA_RUN_ID} AS ANN_DA_RUN_ID
                ,'ade' as ann_fil_type
                ,SUBMTG_STATE_CD
                ,lower('{file}') as src_fil_type
                ,{file}_FIL_DT as src_fil_dt
                ,DA_RUN_ID AS SRC_DA_RUN_ID
                ,fil_cret_dt as src_fil_creat_dt
                ,from_utc_timestamp(current_timestamp(), 'EST') as REC_ADD_TS
                ,null as REC_UPDT_TS
            FROM max_run_id_{file}_{inyear}
        """
        self.prepend(z)

# -----------------------------------------------------------------------------
# CC0 1.0 Universal

# Statement of Purpose

# The laws of most jurisdictions throughout the world automatically confer
# exclusive Copyright and Related Rights (defined below) upon the creator and
# subsequent owner(s) (each and all, an "owner") of an original work of
# authorship and/or a database (each, a "Work").

# Certain owners wish to permanently relinquish those rights to a Work for the
# purpose of contributing to a commons of creative, cultural and scientific
# works ("Commons") that the public can reliably and without fear of later
# claims of infringement build upon, modify, incorporate in other works, reuse
# and redistribute as freely as possible in any form whatsoever and for any
# purposes, including without limitation commercial purposes. These owners may
# contribute to the Commons to promote the ideal of a free culture and the
# further production of creative, cultural and scientific works, or to gain
# reputation or greater distribution for their Work in part through the use and
# efforts of others.

# For these and/or other purposes and motivations, and without any expectation
# of additional consideration or compensation, the person associating CC0 with a
# Work (the "Affirmer"), to the extent that he or she is an owner of Copyright
# and Related Rights in the Work, voluntarily elects to apply CC0 to the Work
# and publicly distribute the Work under its terms, with knowledge of his or her
# Copyright and Related Rights in the Work and the meaning and intended legal
# effect of CC0 on those rights.

# 1. Copyright and Related Rights. A Work made available under CC0 may be
# protected by copyright and related or neighboring rights ("Copyright and
# Related Rights"). Copyright and Related Rights include, but are not limited
# to, the following:

#   i. the right to reproduce, adapt, distribute, perform, display, communicate,
#   and translate a Work

#   ii. moral rights retained by the original author(s) and/or performer(s)

#   iii. publicity and privacy rights pertaining to a person's image or likeness
#   depicted in a Work

#   iv. rights protecting against unfair competition in regards to a Work,
#   subject to the limitations in paragraph 4(a), below

#   v. rights protecting the extraction, dissemination, use and reuse of data in
#   a Work

#   vi. database rights (such as those arising under Directive 96/9/EC of the
#   European Parliament and of the Council of 11 March 1996 on the legal
#   protection of databases, and under any national implementation thereof,
#   including any amended or successor version of such directive) and

#   vii. other similar, equivalent or corresponding rights throughout the world
#   based on applicable law or treaty, and any national implementations thereof.

# 2. Waiver. To the greatest extent permitted by, but not in contravention of,
# applicable law, Affirmer hereby overtly, fully, permanently, irrevocably and
# unconditionally waives, abandons, and surrenders all of Affirmer's Copyright
# and Related Rights and associated claims and causes of action, whether now
# known or unknown (including existing as well as future claims and causes of
# action), in the Work (i) in all territories worldwide, (ii) for the maximum
# duration provided by applicable law or treaty (including future time
# extensions), (iii) in any current or future medium and for any number of
# copies, and (iv) for any purpose whatsoever, including without limitation
# commercial, advertising or promotional purposes (the "Waiver"). Affirmer makes
# the Waiver for the benefit of each member of the public at large and to the
# detriment of Affirmer's heirs and successors, fully intending that such Waiver
# shall not be subject to revocation, rescission, cancellation, termination, or
# any other legal or equitable action to disrupt the quiet enjoyment of the Work
# by the public as contemplated by Affirmer's express Statement of Purpose.

# 3. Public License Fallback. Should any part of the Waiver for any reason be
# judged legally invalid or ineffective under applicable law, then the Waiver
# shall be preserved to the maximum extent permitted taking into account
# Affirmer's express Statement of Purpose. In addition, to the extent the Waiver
# is so judged Affirmer hereby grants to each affected person a royalty-free,
# non transferable, non sublicensable, non exclusive, irrevocable and
# unconditional license to exercise Affirmer's Copyright and Related Rights in
# the Work (i) in all territories worldwide, (ii) for the maximum duration
# provided by applicable law or treaty (including future time extensions), (iii)
# in any current or future medium and for any number of copies, and (iv) for any
# purpose whatsoever, including without limitation commercial, advertising or
# promotional purposes (the "License"). The License shall be deemed effective as
# of the date CC0 was applied by Affirmer to the Work. Should any part of the
# License for any reason be judged legally invalid or ineffective under
# applicable law, such partial invalidity or ineffectiveness shall not
# invalidate the remainder of the License, and in such case Affirmer hereby
# affirms that he or she will not (i) exercise any of his or her remaining
# Copyright and Related Rights in the Work or (ii) assert any associated claims
# and causes of action with respect to the Work, in either case contrary to
# Affirmer's express Statement of Purpose.

# 4. Limitations and Disclaimers.

#   a. No trademark or patent rights held by Affirmer are waived, abandoned,
#   surrendered, licensed or otherwise affected by this document.

#   b. Affirmer offers the Work as-is and makes no representations or warranties
#   of any kind concerning the Work, express, implied, statutory or otherwise,
#   including without limitation warranties of title, merchantability, fitness
#   for a particular purpose, non infringement, or the absence of latent or
#   other defects, accuracy, or the present or absence of errors, whether or not
#   discoverable, all to the greatest extent permissible under applicable law.

#   c. Affirmer disclaims responsibility for clearing rights of other persons
#   that may apply to the Work or any use thereof, including without limitation
#   any person's Copyright and Related Rights in the Work. Further, Affirmer
#   disclaims responsibility for obtaining any necessary consents, permissions
#   or other rights required for any use of the Work.

#   d. Affirmer understands and acknowledges that Creative Commons is not a
#   party to this document and has no duty or obligation with respect to this
#   CC0 or use of the Work.

# For more information, please see
# <http://creativecommons.org/publicdomain/zero/1.0/>