from datetime import date
from types import SimpleNamespace
import pytest

try:
    from MCP10 import MCP10
except ModuleNotFoundError as exc:
    if exc.name != 'MCP10':
        raise
    from taf.MCP.MCP10 import MCP10


class RecordingRunner:
    TMSIS_SCHEMA = 'unused_source_schema'
    RPT_PRD = '2026-05-31'
    st_dt = '2026-05-01'

    def __init__(self):
        self.statements = []

    def append(self, segment, statement):
        self.statements.append(statement)


def synthetic_rows():
    rows = []
    base = []

    def add(plan, identifier='abc', id_type='1', eff='2026-05-01',
            end='2026-05-31', report='2026-05-01', rec=1, active=True,
            state='01', run=1, base_state=None, base_run=None, include_base=True):
        dt = lambda x: date.fromisoformat(x) if x else None
        rows.append((run, state, plan, dt(report), rec, active,
                     dt(eff), dt(end), id_type, identifier))
        if include_base:
            key = (base_run if base_run is not None else run,
                   base_state if base_state is not None else state,
                   plan.strip().upper())
            if key not in base:
                base.append(key)

    add('PAD1', ' ab-c ', ' 1 ')
    add('PAD2', 'def', '2')
    add('NULLID', None)
    add('BLANKID', '   ')
    add('LEADINGID', '000012345')
    add('LEN30', 'a' * 30)
    add('INACTIVE', active=False)
    add('EFFAFTER', eff='2026-06-01')
    add('ENDBEFORE', eff='2026-04-01', end='2026-04-30')
    add('NULLEFF', eff=None)
    add('BOUNDARYSTART', eff='2026-05-01', end='2026-05-01')
    add('BOUNDARYEND', eff='2026-05-31', end='2026-05-31')
    add('NULLEND', end=None)
    add('FUTUREEND', end='9999-12-31')
    add('OLDTFFR', report='2026-04-01')
    add('CSO', state='35', report='2024-01-01')
    add('FILTYPE', state='31', report='2024-01-01')
    add('CSOCASE', state='36', report='2024-01-01')
    add('WRONGRUN', run=2, base_run=1)
    add('WRONGSTATE', state='02', base_state='01')
    add('ORPHAN', include_base=False)
    add(' normalizedkey ', ' cleaned ')
    add('SORTEND', 'end-winner', end='2026-07-01', report='2026-05-01', rec=1)
    add('SORTEND', 'report-loser', end='2026-06-01', report='2026-09-01', rec=99)
    add('SORTEFF', 'eff-winner', eff='2026-05-20', rec=1)
    add('SORTEFF', 'record-loser', eff='2026-05-01', rec=99)
    add('SORTTYPE', 'type-winner', id_type='1', rec=1)
    add('SORTTYPE', 'record-loser', id_type='02', rec=99)
    add('SORTREC', 'record-winner', rec=20)
    add('SORTREC', 'record-loser', rec=10)
    add('SORTREPORT', 'record-winner', report='2026-05-01', rec=20)
    add('SORTREPORT', 'report-loser', report='2026-09-01', rec=10)
    add('NULLVEND', 'dated-winner', end='2026-06-01')
    add('NULLVEND', 'null-loser', end=None, rec=99)
    base.append((1, '01', 'ABSENT'))
    return rows, base


@pytest.fixture(scope='module')
def result(request):
    engine = getattr(request.config, 'mda1570_spark', None)
    if engine is None:
        from pyspark.sql import SparkSession
        engine = SparkSession.getActiveSession()
    if engine is None:
        pytest.fail('An active Spark session is required; this suite does not start compute.')
    rows, base = synthetic_rows()
    engine.createDataFrame(rows, '''tmsis_run_id long, submtg_state_cd string,
        state_plan_id_num string, tmsis_rptg_prd date, rec_num long,
        tmsis_actv_ind boolean, mc_id_efctv_dt date, mc_id_efctv_end_dt date,
        mc_plan_othr_id_type string, mc_plan_othr_id string''').createOrReplaceTempView('mda1570_source')
    engine.createDataFrame(base, 'tms_run_id long, submitting_state string, state_plan_id_num string').createOrReplaceTempView('MC02_Main_RAW')
    engine.createDataFrame([('35', 'MCR', 'CSO'), ('31', 'ELG', 'CSO'),
                            ('36', 'mcr', 'cso')],
        'submtg_state_cd string, fil_type string, submsn_type string').createOrReplaceTempView('state_submsn_type')
    runner = RecordingRunner()
    MCP10(runner).process_10_identifiers('MC02_Main_RAW', 'MC10_Identifier', 'mda1570_source')
    for statement in runner.statements:
        assert 'insert into' not in statement.lower()
        engine.sql(statement)
    frame = engine.sql('select * from MC10_Identifier')
    output = [row.asDict() for row in frame.collect()]
    lookup = {row['state_plan_id_num']: row for row in output}
    joined = [row.asDict() for row in engine.sql('''
        select M.*, I.MC_PLAN_OTHR_ID_TYPE, I.MC_PLAN_OTHR_ID
        from MC02_Main_RAW M left join MC10_Identifier I
          on M.tms_run_id = I.tms_run_id
         and M.submitting_state = I.submitting_state
         and M.state_plan_id_num = I.state_plan_id_num
    ''').collect()]
    # Independent counts detect dropped rows, not merely absence of duplicates.
    counts = engine.sql('''select
        (select count(*) from MC02_Main_RAW) as base_count,
        (select count(*) from MC10_Identifier) as identifier_count,
        (select count(*) from MC10_Identifier_Source) as source_count
    ''').first().asDict()
    value = SimpleNamespace(lookup=lookup, rows=output, joined=joined,
                            counts=counts, schema=frame.schema,
                            statements=runner.statements)
    yield value
    for name in ('mda1570_source', 'MC02_Main_RAW', 'state_submsn_type',
                 'MC10_Identifier_Source', 'MC10_Identifier_Latest1',
                 'MC10_Latest', 'MC10_Identifier_Copy', 'MC10_Active',
                 'MC10_Identifier_Latest2', 'MC10_Date',
                 'MC10_Identifier_Ranked', 'MC10_Identifier', 'MC10_Final'):
        engine.catalog.dropTempView(name)


@pytest.mark.parametrize('plan,expected', [
    ('PAD1', 'AB-C'), ('PAD2', 'DEF'), ('NULLID', None), ('BLANKID', None),
    ('LEADINGID', '000012345'), ('LEN30', 'A' * 30),
    ('NORMALIZEDKEY', 'CLEANED'), ('SORTEND', 'END-WINNER'),
    ('SORTEFF', 'EFF-WINNER'), ('SORTTYPE', 'TYPE-WINNER'),
    ('SORTREC', 'RECORD-WINNER'), ('SORTREPORT', 'RECORD-WINNER'),
    ('NULLVEND', 'DATED-WINNER')
])
def test_values_and_exact_sort_precedence(result, plan, expected):
    assert result.lookup[plan]['MC_PLAN_OTHR_ID'] == expected


@pytest.mark.parametrize('plan', ['INACTIVE', 'EFFAFTER', 'ENDBEFORE', 'NULLEFF',
                                 'OLDTFFR', 'FILTYPE', 'WRONGRUN', 'WRONGSTATE',
                                 'ORPHAN', 'ABSENT'])
def test_ineligible_or_unmatched_excluded(result, plan):
    assert plan not in result.lookup


@pytest.mark.parametrize('plan', ['BOUNDARYSTART', 'BOUNDARYEND', 'NULLEND',
                                 'FUTUREEND', 'CSO', 'CSOCASE'])
def test_month_overlap_and_cso_retained(result, plan):
    assert plan in result.lookup


def test_type_padding(result):
    assert result.lookup['PAD1']['MC_PLAN_OTHR_ID_TYPE'] == '01'
    assert result.lookup['PAD2']['MC_PLAN_OTHR_ID_TYPE'] == '02'
    assert result.lookup['SORTTYPE']['MC_PLAN_OTHR_ID_TYPE'] == '01'


def test_exact_expected_population_and_counts(result):
    expected = {'PAD1', 'PAD2', 'NULLID', 'BLANKID', 'LEADINGID', 'LEN30',
                'BOUNDARYSTART', 'BOUNDARYEND', 'NULLEND', 'FUTUREEND',
                'CSO', 'CSOCASE', 'NORMALIZEDKEY', 'SORTEND', 'SORTEFF',
                'SORTTYPE', 'SORTREC', 'SORTREPORT', 'NULLVEND'}
    assert set(result.lookup) == expected
    assert result.counts['identifier_count'] == len(expected) == 19
    assert result.counts['source_count'] == 34
    keys = [(r['tms_run_id'], r['submitting_state'], r['state_plan_id_num']) for r in result.rows]
    assert len(keys) == len(set(keys)) == 19


def test_base_left_join_preserves_all_plans(result):
    assert len(result.joined) == result.counts['base_count'] == 28
    assert sum(r['state_plan_id_num'] == 'ABSENT' for r in result.joined) == 1
    assert next(r for r in result.joined if r['state_plan_id_num'] == 'ABSENT')['MC_PLAN_OTHR_ID'] is None


def test_only_two_output_elements_and_keys(result):
    assert result.schema.fieldNames() == ['tms_run_id', 'submitting_state',
        'state_plan_id_num', 'MC_PLAN_OTHR_ID_TYPE', 'MC_PLAN_OTHR_ID']
    assert result.schema['MC_PLAN_OTHR_ID_TYPE'].dataType.simpleString() == 'string'
    assert result.schema['MC_PLAN_OTHR_ID'].dataType.simpleString() == 'string'


def test_create_wires_default_source_and_base():
    runner = RecordingRunner()
    MCP10(runner).create()
    sql = '\n'.join(runner.statements).lower()
    assert 'unused_source_schema.tmsis_mc_id' in sql
    assert 'inner join mc02_main_raw' in sql
    assert 'create or replace temporary view mc10_identifier as' in sql


def test_no_reporting_period_in_dedup_order(result):
    ranked = next(s for s in result.statements if 'view MC10_Identifier_Ranked' in s)
    assert 'order by mc_id_efctv_end_dt desc,' in ranked
    assert 'tms_reporting_period' not in ranked
