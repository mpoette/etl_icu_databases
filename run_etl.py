# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = [
#     "polars>=2.2,<2.3",
#     "pandas>=2.2.3,<2.3",
#     "numpy>=2.0,<3",
#     "pyarrow>=17",
#     "duckdb>=1.1",
#     "natsort>=8.4",
#     "chardet>=5.2",
# ]
# ///
"""
Runs the whole ETL (or some steps) from the command line.

With uv, no environment has to be created first: the dependencies listed in
the header above (PEP 723, same list as pyproject.toml) are installed by uv
in a cached environment, which is also used by the steps launched below:
    uv run run_etl.py --check
Without uv: python run_etl.py ... in an environment created from
pyproject.toml or env.yml.

    python run_etl.py                       # every step, settings of paths.json
    python run_etl.py --steps 2 3 4         # only some steps
    python run_etl.py --datasets mimic4     # only MIMIC-IV
    python run_etl.py --mimic4-source postgres --mimic4-pg-service mimiciv
    python run_etl.py --amsterdam-source files --amsterdam-path D:/amsterdamumcdb/
    python run_etl.py --data-dir D:/etl_icu/work --output-dir D:/etl_icu/omop_data
    python run_etl.py --check               # shows the settings and tests the
                                            # postgres connections, runs nothing

Options given on the command line override the configuration file
(paths.json, or --config). The resulting configuration is written to
{data_path}/etl_run_config.json (it contains no password) and passed to each
step through the ETL_PATHS environment variable.

Steps (each one is run in its own Python process, so that memory is given
back to the system between steps):
    0  0_prepare_files.py                vocabulary and medication mapping
    1  1_extract_{db}.py                 extraction of each database
    2  2_harmonize_{db}.py               harmonization of each database
    3  3_harmonize_blendedICU_labels.py  blended labels and diagnoses
    4  4_write_omop.py                   OMOP CDM: blended + one per database
The scripts can still be run one by one (python 1_extract_mimic4.py): they
then read paths.json, or the file given by ETL_PATHS.
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import etl_config

STEP_SCRIPTS = {
    '0': ['0_prepare_files.py'],
    '1': ['1_extract_{db}.py'],
    '2': ['2_harmonize_{db}.py'],
    '3': ['3_harmonize_blendedICU_labels.py'],
    '4': ['4_write_omop.py'],
}


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description='OMOP ETL for MIMIC-IV and AmsterdamUMCdb (per database and blended).',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='PostgreSQL passwords are never accepted on the command line: '
               'use pgpass.conf (~/.pgpass) or the PGPASSWORD environment variable.')
    p.add_argument('--config', help='configuration file (default: paths.json '
                                    'next to this script, or $ETL_PATHS)')
    p.add_argument('--steps', nargs='+', choices=list(STEP_SCRIPTS),
                   default=list(STEP_SCRIPTS), help='steps to run (default: all)')
    p.add_argument('--datasets', nargs='+', choices=list(etl_config.POSTGRES_DATASETS),
                   help='databases to process (default: "datasets" of the configuration)')

    g = p.add_argument_group('folders')
    g.add_argument('--data-dir', help='intermediate ETL files (data_path)')
    g.add_argument('--output-dir', help='OMOP outputs (omop_output_path)')
    g.add_argument('--vocabulary', help='Athena vocabulary folder')
    g.add_argument('--pg-tmp-dir', help='temporary csv files of the postgres exports')

    for ds, name in (('mimic4', 'MIMIC-IV'), ('amsterdam', 'AmsterdamUMCdb')):
        g = p.add_argument_group(name)
        g.add_argument(f'--{ds}-source', choices=etl_config.SOURCE_TYPES,
                       help='read the raw files or a PostgreSQL database')
        g.add_argument(f'--{ds}-path', help='folder of the csv.gz files')
        g.add_argument(f'--{ds}-pg-service', help='libpq service name (pg_service.conf)')
        g.add_argument(f'--{ds}-pg-host')
        g.add_argument(f'--{ds}-pg-port')
        g.add_argument(f'--{ds}-pg-dbname')
        g.add_argument(f'--{ds}-pg-user')
        if ds == 'amsterdam':
            g.add_argument('--amsterdam-pg-schema', help='schema of the AmsterdamUMCdb tables')

    p.add_argument('--overwrite-raw', action='store_true',
                   help='convert / export the raw tables again even if their parquet files exist')
    p.add_argument('--check', action='store_true',
                   help='show the resolved settings, test the postgres connections and stop')
    return p.parse_args(argv)


def apply_overrides(raw, args):
    """Applies the command line options to the configuration (as written)."""
    raw = json.loads(json.dumps(raw))  # deep copy
    if args.data_dir:
        raw['data_path'] = args.data_dir
    if args.output_dir:
        raw['omop_output_path'] = args.output_dir
    if args.vocabulary:
        raw['vocabulary'] = args.vocabulary
    if args.pg_tmp_dir:
        raw.setdefault('postgres_client', {})['tmp_dir'] = args.pg_tmp_dir
    if args.overwrite_raw:
        raw['overwrite_raw_parquet'] = True
    if args.datasets:
        raw['datasets'] = args.datasets

    sources = raw.setdefault('sources', {})
    for ds in etl_config.POSTGRES_DATASETS:
        src = sources.get(ds, {})
        opt = vars(args)
        if opt[f'{ds}_source']:
            src['type'] = opt[f'{ds}_source']
        if opt[f'{ds}_path']:
            src['path'] = opt[f'{ds}_path']
        pg = src.get('postgres', {})
        for key in ('service', 'host', 'port', 'dbname', 'user'):
            if opt.get(f'{ds}_pg_{key}'):
                pg[key] = opt[f'{ds}_pg_{key}']
        if ds == 'amsterdam' and args.amsterdam_pg_schema:
            pg['schema'] = args.amsterdam_pg_schema
        if pg:
            src['postgres'] = pg
        if src:
            sources[ds] = src
    return raw


def describe(pth):
    """Readable summary of the resolved configuration."""
    lines = [f"  data_path          {pth['data_path']}",
             f"  omop_output_path   {pth['omop_output_path']}",
             f"  vocabulary         {pth['vocabulary']}",
             f"  datasets           {', '.join(pth['datasets'])}"]
    for ds in pth['datasets']:
        kind = pth[f'{ds}_source_type']
        if kind == 'files':
            lines.append(f"  {ds:<18} files: {pth[f'{ds}_source_path']}")
        else:
            cfg = pth[f'{ds}_postgres']
            conn = ', '.join(f'{k}={cfg[k]}' for k in ('service', 'host', 'port', 'dbname', 'user')
                             if cfg.get(k)) or 'libpq environment variables'
            lines.append(f"  {ds:<18} postgres: {conn}")
    return '\n'.join(lines)


def check_postgres(pth):
    from database_processing.postgres_export import check_connection
    ok = True
    for ds in pth['datasets']:
        if pth[f'{ds}_source_type'] != 'postgres':
            continue
        try:
            print(f'  {ds}: connected to "{check_connection(pth[f"{ds}_postgres"])}"')
        except Exception as e:  # report every source
            ok = False
            print(f'  {ds}: connection FAILED\n{e}')
    return ok


def main(argv=None):
    # Messages from psql may contain characters the console cannot show.
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(errors='replace')
    args = parse_args(argv)
    raw = etl_config.read_raw_config(args.config)
    raw = apply_overrides(raw, args)
    pth = etl_config.resolve(raw)
    print('ETL settings:\n' + describe(pth))

    if not check_postgres(pth):
        sys.exit(1)
    if args.check:
        return

    # Effective configuration, given to every step through ETL_PATHS.
    Path(pth['data_path']).mkdir(parents=True, exist_ok=True)
    run_cfg = Path(pth['data_path']) / 'etl_run_config.json'
    with open(run_cfg, 'w', encoding='utf-8') as f:
        json.dump(raw | {'data_path': pth['data_path']}, f, indent=2)
    env = dict(os.environ, **{etl_config.ENV_CONFIG: str(run_cfg)})

    for step in sorted(args.steps):
        for script in STEP_SCRIPTS[step]:
            for name in sorted({script.format(db=ds) for ds in pth['datasets']}):
                print(f'\n=== step {step}: {name} ===', flush=True)
                t0 = time.time()
                res = subprocess.run([sys.executable, name], cwd=etl_config.REPO_DIR, env=env)
                if res.returncode != 0:
                    print(f'*** {name} failed (exit code {res.returncode}), stopping.')
                    sys.exit(res.returncode)
                print(f'--- {name}: done in {time.time() - t0:.0f} s', flush=True)


if __name__ == '__main__':
    main()
