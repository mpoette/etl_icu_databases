"""
Tests of the death / treatment limitation / stay order changes, on small
invented data (no patient data). Run from the root of the repository:
    uv run python tests/test_target_fixes.py
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mimic4_preprocessing.mimic4preparator import mimic4Preparator
from amsterdam_preprocessing.AmsterdamPreparator import AmsterdamPreparator
from blended_preprocessing.omop_conversion import OMOP_converter
from database_processing.dataprocessor import DataProcessor

T0 = datetime(2150, 3, 3, 14, 20)
H = timedelta(hours=1)


def test_icu_mortality():
    stays = pl.LazyFrame({
        # 1 died in the ICU, 2 died 3 h after outtime, 3 died on the ward 5 days
        # later, 4 alive, 5 and 6: two ICU stays of the same admission, death
        # during the second one, 7: no outtime recorded (the rule cannot be
        # checked), death days after the admission.
        'stay_id':   [1, 2, 3, 4, 5, 6, 7],
        'hadm_id':   [10, 20, 30, 40, 50, 50, 60],
        'intime':    [T0] * 5 + [T0 + 100 * H, T0],
        'outtime':   [T0 + 48 * H] * 5 + [T0 + 150 * H, None],
        'deathtime': [T0 + 47 * H, T0 + 51 * H, T0 + 168 * H, None, T0 + 149 * H, T0 + 149 * H,
                      T0 + 100 * H],
    })
    out = mimic4Preparator.icu_mortality(stays, tolerance_hours=6).collect().sort('stay_id')
    assert out['icu_expire_flag'].to_list() == [1, 1, 0, 0, 0, 1, 0], out
    out0 = mimic4Preparator.icu_mortality(stays, tolerance_hours=0).collect().sort('stay_id')
    assert out0['icu_expire_flag'].to_list() == [1, 0, 0, 0, 0, 1, 0], out0


def test_stay_order_and_year():
    stays = pl.LazyFrame({
        'subject_id': [7, 7, 8],
        'stay_id': [71, 72, 81],
        'intime': [datetime(2152, 5, 1), datetime(2150, 1, 1), datetime(2180, 1, 1)],
    })
    patients = pl.LazyFrame({'subject_id': [7, 8],
                             'anchor_year': [2150, 2180],
                             'anchor_year_group': ['2008 - 2010', '2017 - 2019']})
    out = mimic4Preparator.stay_order_and_year(stays, patients).collect().sort('stay_id')
    assert out['stay_rank'].to_list() == [2, 1, 1], out
    assert out['admission_year_group'].to_list() == ['2010 - 2012', '2008 - 2010',
                                                     '2017 - 2019'], out


def test_treatment_limitation():
    ms = 3_600_000
    listitems = pl.LazyFrame({
        'admissionid': [1, 1, 1, 2, 3, 4],
        'itemid': [10673, 10673, 10673, 10673, 10673, 9999],
        'value': ['I', 'II', 'III', 'I', 'III', 'III'],
        'registeredat': [1 * ms, 10 * ms, 30 * ms, 5 * ms, 1000 + 7 * ms, 2 * ms],
    })
    admissions = pl.LazyFrame({'admissionid': [1, 2, 3, 4],
                               'admittedat': [0, 0, 1000, 0]})
    out = (AmsterdamPreparator.treatment_limitation(listitems, admissions)
           .collect().sort('admissionid'))
    # 1: limitation at 10 h, withdrawal at 30 h; 2: level I only -> absent;
    # 3: withdrawal at 7 h is also a limitation; 4: other item -> absent.
    assert out['admissionid'].to_list() == [1, 3], out
    # rounded: polars may divide by multiplying with 1/3600000
    assert out['lim_h'].round(6).to_list() == [10.0, 7.0], out
    assert out['arret_h'].round(6).to_list() == [30.0, 7.0], out


def _converter(labels):
    conv = object.__new__(OMOP_converter)
    conv.ref_date = datetime(2000, 1, 1)
    conv.labels = labels
    conv.visit_mapper = pd.Series({p: 200 + i for i, p in enumerate(labels.patient)})
    vo = pd.DataFrame({'visit_occurrence_id': labels.patient.map(conv.visit_mapper),
                       'person_id': labels.uniquepid.map({'a': 1, 'b': 2})})
    conv.visit_occurrence = vo.set_index('visit_occurrence_id', drop=False)
    conv.observation = pd.DataFrame({c: pd.Series([], dtype=object) for c in
                                     ['observation_id', 'person_id', 'observation_concept_id',
                                      'observation_date', 'observation_datetime',
                                      'value_as_string', 'visit_occurrence_id',
                                      'observation_source_value']})
    conv._concat = DataProcessor._concat.__get__(conv)
    return conv


def test_omop_preceding_and_observations():
    labels = pd.DataFrame({'patient': ['ams-1', 'ams-2', 'ams-3'],
                           'uniquepid': ['a', 'a', 'b'],
                           'stay_rank': [2, 1, 1],
                           'admission_year_group': ['2010-2016', '2003-2009', '2010-2016'],
                           'lim_h': [10.0, None, -2.0],
                           'arret_h': [30.0, None, None]})
    conv = _converter(labels)
    prec = conv._preceding_visits(conv.visit_occurrence)
    # stay ams-1 (rank 2) follows ams-2 (rank 1) of the same person
    assert prec.tolist() == [201, pd.NA, pd.NA], prec

    conv.labels.index = conv.labels.patient.map(conv.visit_mapper)
    conv._add_source_observation(value_column='admission_year_group',
                                 source_value='admission_year_group')
    conv._add_source_observation(hours_column='lim_h', source_value='limitation_therapeutique')
    conv._add_source_observation(hours_column='arret_h', source_value='arret_therapeutique')
    obs = conv.observation
    assert len(obs) == 3 + 2 + 1, obs
    lim = obs[obs.observation_source_value == 'limitation_therapeutique'].sort_values('visit_occurrence_id')
    assert lim.observation_datetime.tolist() == [pd.Timestamp('2000-01-01 10:00'),
                                                 pd.Timestamp('1999-12-31 22:00')], lim
    assert lim.person_id.tolist() == [1, 2]
    arr = obs[obs.observation_source_value == 'arret_therapeutique']
    assert arr.observation_datetime.tolist() == [pd.Timestamp('2000-01-02 06:00')]
    assert (obs.observation_concept_id == 0).all()
    # absent column (e.g. a database without limitation data): nothing added
    conv._add_source_observation(hours_column='absent', source_value='x')
    assert len(conv.observation) == 6


if __name__ == '__main__':
    for name, f in list(globals().items()):
        if name.startswith('test_'):
            f()
            print('ok  ', name)
