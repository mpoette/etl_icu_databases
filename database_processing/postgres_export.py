"""
Exports PostgreSQL tables to parquet files with bounded memory.

For each table:
    1. psql writes `COPY (SELECT ...) TO STDOUT (FORMAT csv)` to a temporary
       csv file (the data never goes through Python);
    2. DuckDB converts the csv file to parquet with explicit column types
       (bounded memory, spills to disk);
    3. the number of rows of the parquet file is checked against
       `SELECT count(*)` in postgres;
    4. the temporary csv file is removed.
The temporary file needs as much free disk space as the uncompressed table
(about 30 GB for chartevents): set "tmp_dir" in the postgres settings to put
it on a large disk (default: next to the parquet file).

Column types mimic the csv.gz -> parquet conversion of the official files, so
that the rest of the pipeline is unchanged:
    * integers -> BIGINT, floating point / numeric -> DOUBLE,
    * timestamps -> 'YYYY-MM-DD HH24:MI:SS' strings, dates -> 'YYYY-MM-DD',
    * char(n) -> trimmed strings (char columns are blank-padded in PostgreSQL),
    * NULL -> null.

Connection settings come from paths.json:
    "mimic4_postgres": {"host": "localhost", "port": 5432, "dbname": "mimiciv",
                        "psql": "C:/Program Files/PostgreSQL/16/bin/psql.exe",
                        "schemas": {"icu": "mimiciv_icu", "hosp": "mimiciv_hosp"},
                        "tmp_dir": null}
The password is never stored in the code or in paths.json: psql reads it from
%APPDATA%/postgresql/pgpass.conf (~/.pgpass on Linux) or from the PGPASSWORD
environment variable.
"""
import os
import shutil
import subprocess
from pathlib import Path

import resource_limits

_INT_TYPES = {'smallint', 'integer', 'bigint'}
_FLOAT_TYPES = {'double precision', 'real', 'numeric'}


def _psql_cmd(cfg, sql):
    psql = cfg.get('psql') or shutil.which('psql') or 'psql'
    # Connection settings that are not given are left to libpq (PGHOST,
    # PGPORT, PGUSER, PGDATABASE, PGSERVICE environment variables).
    cmd = [psql, '-X', '-w', '-q', '-v', 'ON_ERROR_STOP=1']
    for key, flag in (('host', '-h'), ('port', '-p'), ('user', '-U'), ('dbname', '-d')):
        if cfg.get(key):
            cmd += [flag, str(cfg[key])]
    return cmd + ['-c', sql]


def _env():
    env = dict(os.environ)
    env['PGCLIENTENCODING'] = 'UTF8'
    return env


def _query_lines(cfg, sql):
    out = subprocess.run(_psql_cmd(cfg, sql) + ['-At', '-F', '\t'],
                         capture_output=True, env=_env(), check=False)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.decode('utf-8', 'replace'))
    return [line.split('\t') for line in out.stdout.decode('utf-8').splitlines() if line]


def table_columns(cfg, schema, table):
    rows = _query_lines(cfg, f"""
        SELECT column_name, data_type FROM information_schema.columns
        WHERE table_schema = '{schema}' AND table_name = '{table}'
        ORDER BY ordinal_position""")
    if not rows:
        raise ValueError(f'Table {schema}.{table} not found or empty schema.')
    return rows


def _select_and_types(columns):
    """SELECT expressions for postgres and DuckDB types of the csv columns."""
    exprs, types = [], {}
    for name, dtype in columns:
        col = f'"{name}"'
        if dtype in _INT_TYPES:
            exprs.append(col)
            types[name] = 'BIGINT'
        elif dtype in _FLOAT_TYPES:
            exprs.append(col)
            types[name] = 'DOUBLE'
        elif dtype.startswith('timestamp'):
            exprs.append(f"to_char({col}, 'YYYY-MM-DD HH24:MI:SS') AS {col}")
            types[name] = 'VARCHAR'
        elif dtype == 'date':
            exprs.append(f"to_char({col}, 'YYYY-MM-DD') AS {col}")
            types[name] = 'VARCHAR'
        elif dtype == 'character':
            exprs.append(f'rtrim({col}) AS {col}')
            types[name] = 'VARCHAR'
        elif dtype == 'boolean':
            exprs.append(col)
            types[name] = 'BOOLEAN'
        else:
            exprs.append(f'{col}::text AS {col}')
            types[name] = 'VARCHAR'
    return ', '.join(exprs), types


def _csv_to_parquet(pth_csv, pth_parquet, types, tmp_dir):
    import duckdb

    def q(s):
        return "'" + str(s).replace("'", "''") + "'"

    columns = '{' + ', '.join(f'{q(c)}: {q(t)}' for c, t in types.items()) + '}'
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit={q(resource_limits.DUCKDB_MEMORY_LIMIT)}")
        con.execute(f"SET threads={int(resource_limits.DUCKDB_THREADS)}")
        con.execute(f"SET temp_directory={q(Path(tmp_dir).as_posix())}")
        con.execute(f"""COPY (SELECT * FROM read_csv({q(Path(pth_csv).as_posix())},
                                header=true, delim=',', quote='"', escape='"',
                                auto_detect=false, columns={columns}))
                        TO {q(Path(pth_parquet).as_posix())} (FORMAT parquet)""")
        return con.execute(f"SELECT count(*) FROM read_parquet({q(Path(pth_parquet).as_posix())})"
                           ).fetchone()[0]
    finally:
        con.close()


def pg_table_to_parquet(cfg, schema, table, pth_tgt):
    """Exports schema.table to pth_tgt (parquet). Returns the number of rows."""
    print(f'Writing {pth_tgt} from postgres {schema}.{table}', flush=True)
    pth_tgt = Path(pth_tgt)
    pth_tgt.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(cfg.get('tmp_dir') or pth_tgt.parent / 'pg_tmp')
    tmp_dir.mkdir(parents=True, exist_ok=True)
    pth_csv = tmp_dir / f'{schema}.{table}.csv'
    pth_part = Path(str(pth_tgt) + '.part')

    select, types = _select_and_types(table_columns(cfg, schema, table))
    sql = f'COPY (SELECT {select} FROM "{schema}"."{table}") TO STDOUT WITH (FORMAT csv, HEADER true)'
    try:
        with open(pth_csv, 'wb') as f:
            out = subprocess.run(_psql_cmd(cfg, sql), stdout=f, stderr=subprocess.PIPE,
                                 env=_env(), check=False)
        if out.returncode != 0:
            raise RuntimeError(f'psql failed on {schema}.{table}: '
                               f'{out.stderr.decode("utf-8", "replace")}')
        print(f'  csv: {pth_csv.stat().st_size / 1e9:.1f} GB', flush=True)
        n_rows = _csv_to_parquet(pth_csv, pth_part, types, tmp_dir)
        n_pg = int(_query_lines(cfg, f'SELECT count(*) FROM "{schema}"."{table}"')[0][0])
        if n_rows != n_pg:
            raise RuntimeError(f'{schema}.{table}: {n_rows} rows written, {n_pg} in postgres.')
        os.replace(pth_part, pth_tgt)
    finally:
        pth_csv.unlink(missing_ok=True)
        pth_part.unlink(missing_ok=True)
    print(f'  -> {n_rows:,} rows (= postgres count)', flush=True)
    return n_rows
