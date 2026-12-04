from taf.MCP.MCP import MCP


class MCP10(MCP):
    """MDA-1570: select one MCR00010 identifier record per base plan.

    Draft implements the supplied Step 10. MCP_016 output cleaning rules
    must be reviewed before release; no invalid-type filtering is inferred.
    Effective/end dates remain source dates for screening and ranking.
    """

    def process_10_identifiers(self, runtbl, outtbl, source_table=None):
        source = source_table or f"{self.mcp.TMSIS_SCHEMA}.Tmsis_Mc_Id"
        # Normalize the plan key before the inherited base-population join.
        self.mcp.append(type(self).__name__, f"""
            create or replace temporary view MC10_Identifier_Source as
            select * except (state_plan_id_num),
                   nullif(trim(upper(state_plan_id_num)), '') as state_plan_id_num
            from {source}
        """)
        self.screen_runid(
            "MC10_Identifier_Source", runtbl, self.srtlist,
            "MC10_Identifier_Latest1", "M"
        )
        self.count_rows("MC10_Identifier_Latest1", "cnt_latest", "MC10_Latest")
        cols10 = [
            "tmsis_run_id as tms_run_id",
            "submtg_state_cd as submitting_state",
            "submtg_state_cd",
            "state_plan_id_num",
            "tmsis_rptg_prd as tms_reporting_period",
            "rec_num as record_number",
            "mc_id_efctv_dt",
            "mc_id_efctv_end_dt",
            "case when trim(mc_plan_othr_id_type) rlike '^[0-9]$' "
            "then concat('0', trim(mc_plan_othr_id_type)) "
            "else nullif(trim(mc_plan_othr_id_type), '') end as MC_PLAN_OTHR_ID_TYPE",
            "nullif(trim(upper(mc_plan_othr_id)), '') as MC_PLAN_OTHR_ID",
        ]
        self.copy_activerows(
            "MC10_Identifier_Latest1", cols10, "", "MC10_Identifier_Copy"
        )
        self.count_rows("MC10_Identifier_Copy", "cnt_active", "MC10_Active")
        self.screen_dates(
            "MC10_Identifier_Copy", self.srtlist,
            "mc_id_efctv_dt", "mc_id_efctv_end_dt", "MC10_Identifier_Latest2"
        )
        self.count_rows("MC10_Identifier_Latest2", "cnt_date", "MC10_Date")
        # Do not use remove_duprecs: that helper sorts reporting period first.
        self.mcp.append(type(self).__name__, f"""
            create or replace temporary view MC10_Identifier_Ranked as
            select *, row_number() over (
                partition by {','.join(self.srtlist)}
                order by mc_id_efctv_end_dt desc,
                         mc_id_efctv_dt desc,
                         MC_PLAN_OTHR_ID_TYPE asc,
                         record_number desc
            ) as _wanted_mc10
            from MC10_Identifier_Latest2
        """)
        self.mcp.append(type(self).__name__, f"""
            create or replace temporary view {outtbl} as
            select {','.join(self.srtlist)},
                   MC_PLAN_OTHR_ID_TYPE, MC_PLAN_OTHR_ID
            from MC10_Identifier_Ranked
            where _wanted_mc10 = 1
        """)
        self.count_rows(outtbl, "cnt_final", "MC10_Final")

    def create(self):
        self.process_10_identifiers("MC02_Main_RAW", "MC10_Identifier")
