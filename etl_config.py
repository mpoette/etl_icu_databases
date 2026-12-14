"""
Loads the ETL configuration: where the source databases are, where the
intermediate files go and where the OMOP outputs are written.

Configuration file
------------------
The configuration is a JSON file, `paths.json` at the root of the repository
by default. It is personal (it contains your own folders) and is not
versioned: copy `paths.example.json` to `paths.json` and edit it. Another
file can be used with the ETL_PATHS environment variable, which is what
`run_etl.py --config ...` does.

    {
      "data_path": "D:/etl_icu/work/",           # intermediate ETL files
      "omop_output_path": "D:/etl_icu/omop_data/", # final OMOP outputs
      "vocabulary": "D:/athena/vocabulary/",      # Athena download (CONCEPT.csv...)
      "datasets": ["mimic4", "amsterdam"],        # databases processed
      "sources": {
        "mimic4": {"type": "files",               # "files" or "postgres"
                   "path": "D:/physionet/mimic-iv-3.1/",
                   "postgres": {"service": "mimiciv",
                                "schemas": {"icu": "mimiciv_icu",
                                            "hosp": "mimiciv_hosp"}}},
        "amsterdam": {"type": "postgres",
                      "path": "D:/amsterdamumcdb/",
                      "postgres": {"service": "amsterdamumcdb",
                                   "schema": "amsterdamumcdb"}}
      },
      "postgres_client": {"psql": null, "tmp_dir": null},
      "overwrite_raw_parquet": false
    }

Relative paths are resolved from the root of the repository, so the scripts
can be launched from any folder.

PostgreSQL credentials
----------------------
No password is ever read from this file (a "password" key is refused).
The recommended setup is a libpq *service*: the connection settings (host,
port, dbname, user) live in your personal service file and the password in
your personal password file, both outside the repository:
    * Windows: %APPDATA%/postgresql/.pg_service.conf and
               %APPDATA%/postgresql/pgpass.conf
    * Linux/macOS: ~/.pg_service.conf and ~/.pgpass (chmod 600)
"host", "port", "dbname" and "user" may also be given in the "postgres"
block, or through the PGHOST, PGPORT, PGDATABASE, PGUSER (and PGPASSWORD)
environment variables. See database_processing/postgres_export.py.

Output of load_paths()
----------------------
A flat dictionary, the format the rest of the code has always used:
    data_path, omop_output_path, vocabulary, auxillary_files, user_input,
    medication_mapping_files      -> absolute folders ending with '/'
    datasets                      -> list of processed databases
    {db}_source_type              -> 'files' or 'postgres'
    {db}_source_path              -> folder of the raw files (if any)
    {db}_postgres                 -> connection settings (postgres sources)
    overwrite_raw_parquet         -> bool
"""
import json
import os
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent

# Environment variable that points to the configuration file to use.
ENV_CONFIG = 'ETL_PATHS'

# Databases handled by the pipeline (eicu, hirid and mimic3 are upstream
# BlendedICU code, not migrated: files only).
KNOWN_DATASETS = ('mimic4', 'amsterdam', 'eicu', 'hirid', 'mimic3')
POSTGRES_DATASETS = ('mimic4', 'amsterdam')
SOURCE_TYPES = ('files', 'postgres')

# Folders shipped with the repository, used unless overridden.
_DEFAULT_FOLDERS = {
    'auxillary_files': 'auxillary_files/',
    'user_input': 'auxillary_files/user_input/',
    'medication_mapping_files': 'auxillary_files/medication_mapping_files/',
    'vocabulary': 'auxillary_files/OMOP_vocabulary/',
}

# Settings allowed in a "postgres" block. The password is deliberately absent.
_PG_CONNECTION_KEYS = ('service', 'host', 'port', 'dbname', 'user')
_PG_FILE_KEYS = ('service_file', 'passfile')


def config_path():
    """Path of the configuration file in use."""
    return Path(os.environ.get(ENV_CONFIG) or REPO_DIR / 'paths.json')


def folder(pth):
    """Absolute folder path with a trailing '/'. Relative paths are resolved
    from the root of the repository."""
    pth = Path(os.path.expandvars(os.path.expanduser(str(pth))))
    if not pth.is_absolute():
        pth = REPO_DIR / pth
    return pth.resolve().as_posix().rstrip('/') + '/'


def read_raw_config(pth=None):
    """Reads the JSON configuration file as written by the user."""
    pth = Path(pth) if pth else config_path()
    if not pth.is_file():
        raise FileNotFoundError(
            f'Configuration file not found: {pth}\n'
            'Copy paths.example.json to paths.json and set your folders, '
            f'or point the {ENV_CONFIG} environment variable to your file.')
    with open(pth, encoding='utf-8') as f:
        return json.load(f)


def _check_no_secret(block, where):
    for key in block:
        if 'password' in key.lower() and key != 'passfile':
            raise ValueError(
                f'"{key}" found in {where}: passwords must not be stored in '
                'the configuration. Use pgpass.conf / ~/.pgpass or the '
                'PGPASSWORD environment variable.')


def _postgres_settings(dataset, block, client, data_path):
    """Connection settings of one postgres source (no password)."""
    _check_no_secret(block, f'sources.{dataset}.postgres')
    _check_no_secret(client, 'postgres_client')
    cfg = {k: block[k] for k in _PG_CONNECTION_KEYS if block.get(k)}
    for k in _PG_FILE_KEYS:
        if block.get(k) or client.get(k):
            cfg[k] = str(block.get(k) or client.get(k))
    if dataset == 'mimic4':
        cfg['schemas'] = block.get('schemas', {'icu': 'mimiciv_icu',
                                               'hosp': 'mimiciv_hosp'})
    else:
        cfg['schema'] = block.get('schema', 'public')
    # Optional renaming of tables, e.g. {"numericitems": "numericitems_v2"}.
    cfg['tables'] = block.get('tables', {})
    cfg['psql'] = block.get('psql') or client.get('psql')
    cfg['tmp_dir'] = folder(block.get('tmp_dir') or client.get('tmp_dir')
                            or data_path + 'pg_tmp/')
    return cfg


def _sources_from_legacy_keys(raw):
    """Supports the former flat format ({db}_source_path, mimic4_postgres)."""
    sources = {}
    for ds in KNOWN_DATASETS:
        src = {}
        if raw.get(f'{ds}_source_path'):
            src = {'type': 'files', 'path': raw[f'{ds}_source_path']}
        if raw.get(f'{ds}_postgres'):
            src = {**src, 'type': 'postgres', 'postgres': raw[f'{ds}_postgres']}
        if src:
            sources[ds] = src
    return sources


def resolve(raw):
    """Turns a configuration (as written by the user) into the flat
    dictionary used by the pipeline. See the module docstring."""
    if not raw.get('data_path'):
        raise ValueError('"data_path" (folder of the intermediate ETL files) '
                         'is required in the configuration.')
    data_path = folder(raw['data_path'])
    pth = {'data_path': data_path,
           'omop_output_path': folder(raw.get('omop_output_path')
                                      or data_path + 'omop_data/'),
           'overwrite_raw_parquet': bool(raw.get('overwrite_raw_parquet', False))}
    for key, default in _DEFAULT_FOLDERS.items():
        pth[key] = folder(raw.get(key) or default)

    sources = raw.get('sources') or _sources_from_legacy_keys(raw)
    client = raw.get('postgres_client', {})
    for ds, src in sources.items():
        if ds not in KNOWN_DATASETS:
            raise ValueError(f'Unknown database "{ds}" in sources '
                             f'(known: {", ".join(KNOWN_DATASETS)}).')
        kind = src.get('type', 'files')
        if kind not in SOURCE_TYPES:
            raise ValueError(f'sources.{ds}.type must be "files" or "postgres", not "{kind}".')
        if kind == 'postgres' and ds not in POSTGRES_DATASETS:
            raise ValueError(f'{ds} can only be read from files.')
        pth[f'{ds}_source_type'] = kind
        if src.get('path'):
            pth[f'{ds}_source_path'] = folder(src['path'])
        if kind == 'files' and not src.get('path'):
            raise ValueError(f'sources.{ds}.path is required when type is "files".')
        if kind == 'postgres':
            pth[f'{ds}_postgres'] = _postgres_settings(ds, src.get('postgres', {}),
                                                       client, data_path)

    pth['datasets'] = list(raw.get('datasets') or
                           [ds for ds in POSTGRES_DATASETS if ds in sources])
    for ds in pth['datasets']:
        if f'{ds}_source_type' not in pth:
            raise ValueError(f'"{ds}" is listed in datasets but has no entry in sources.')
    return pth


def load_paths(pth=None):
    """Reads and resolves the configuration file (paths.json or $ETL_PATHS)."""
    return resolve(read_raw_config(pth))


def load_settings():
    """Processing options of config.json (versioned, not personal)."""
    with open(REPO_DIR / 'config.json', encoding='utf-8') as f:
        return json.load(f)
