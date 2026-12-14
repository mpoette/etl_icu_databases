"""
Checks that every concept used by the ETL to map a source term belongs to the
corresponding INDICATE concept set (https://indicate-eu.github.io/data-dictionary).

Sources checked:
    * auxillary_files/user_input/timeseries_variables.csv (concept_id) against
      the concept set given in auxillary_files/user_input/indicate_concept_sets.csv;
    * the OBSERVATION / CONCEPT ids for height and weight (omop_conversion.py);
    * medications_v11.json: an ingredient whose name matches an INDICATE
      medication concept set must use a concept of that set.

The resolved concept sets are read from the INDICATE GitHub repository
(concept_sets_resolved/<id>.json).

usage (from the blended_script folder):
    python -m omopize.check_indicate
Exit code 1 if a mapped concept is outside its INDICATE concept set.
"""
import json
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import chardet
import pandas as pd

RAW = 'https://raw.githubusercontent.com/indicate-eu/data-dictionary/main/'
TREE = 'https://api.github.com/repos/indicate-eu/data-dictionary/git/trees/HEAD?recursive=1'
ROOT = Path(__file__).resolve().parents[1]
USER_INPUT = ROOT / 'auxillary_files/user_input'

# concepts written by omop_conversion.py for flat variables
OBSERVATION_CONCEPTS = {'raw_height': 607590, 'raw_weight': 4099154}


def _get(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'blendedicu-indicate-check'})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode('utf-8'))


def _read_json(pth):
    raw = open(pth, 'rb').read()
    return json.loads(raw.decode(chardet.detect(raw)['encoding']))


def load_indicate():
    """Returns (sets, resolved): set metadata and resolved concepts per set."""
    paths = [t['path'] for t in _get(TREE)['tree'] if t['type'] == 'blob']
    set_paths = [p for p in paths if p.startswith('concept_sets/') and p.endswith('.json')]
    res_paths = [p for p in paths if p.startswith('concept_sets_resolved/') and p.endswith('.json')]
    with ThreadPoolExecutor(8) as ex:
        sets = list(ex.map(lambda p: _get(RAW + p), set_paths))
        resolved = list(ex.map(lambda p: _get(RAW + p), res_paths))
    sets = pd.DataFrame([{'cs_id': s['id'], 'name': s['name'],
                          'category': s['metadata']['translations']['en'].get('category'),
                          'status': s['metadata'].get('reviewStatus')} for s in sets])
    resolved = pd.DataFrame([{'cs_id': r['conceptSetId'], 'concept_id': c['conceptId'],
                              'concept_name': c['conceptName']}
                             for r in resolved for c in r.get('resolvedConcepts', [])])
    return sets, resolved


def check(sets, resolved):
    members = set(zip(resolved.cs_id, resolved.concept_id))
    live = sets[sets.status != 'deprecated']
    rows = []

    ts = pd.read_csv(USER_INPUT / 'timeseries_variables.csv', sep=';')
    cs = pd.read_csv(USER_INPUT / 'indicate_concept_sets.csv', sep=';')
    cs_of = dict(zip(cs.variable, cs.indicate_cs_id))
    used = dict(zip(ts.blended, ts.concept_id.astype(int))) | OBSERVATION_CONCEPTS
    for var, cid in used.items():
        cs_id = cs_of.get(var)
        if pd.isna(cs_id):
            rows.append((var, cid, None, 'no INDICATE set'))
            continue
        ok = (int(cs_id), cid) in members
        rows.append((var, cid, int(cs_id), 'ok' if ok else 'NOT IN SET'))

    meds = _read_json(ROOT / 'auxillary_files/medications_v11.json')
    med_sets = live[live.category == 'Medications']
    for name, val in meds.items():
        cid = int(val['blended'])
        hits = med_sets[med_sets.name.str.lower() == name.lower()]
        if hits.empty:
            continue
        ok = any((int(c), cid) in members for c in hits.cs_id)
        rows.append((f'medication:{name}', cid, int(hits.cs_id.iloc[0]),
                     'ok' if ok else 'NOT IN SET'))

    return pd.DataFrame(rows, columns=['variable', 'concept_id', 'indicate_cs_id', 'status'])


def main():
    sets, resolved = load_indicate()
    report = check(sets, resolved)
    pd.set_option('display.max_rows', 500)
    pd.set_option('display.width', 200)
    print(report.to_string(index=False))
    bad = report[report.status == 'NOT IN SET']
    print(f'\n{(report.status == "ok").sum()} ok, {len(bad)} not in their INDICATE set, '
          f'{(report.status == "no INDICATE set").sum()} without INDICATE set.')
    return 1 if len(bad) else 0


if __name__ == '__main__':
    sys.exit(main())
