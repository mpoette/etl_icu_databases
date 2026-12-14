"""
Exports PostgreSQL tables to parquet files with bounded memory.

Used when a source database is configured with "type": "postgres" in
paths.json (see etl_config.py). The parquet files are identical to the ones
obtained from the official csv.gz files, so the rest of the pipeline does not
depend on the source type.

For each table:
    1. psql writes `COPY (SELECT ...) TO STDOUT (FORMAT csv)` to a temporary
       csv file (the data never goes through Python);
    2. DuckDB converts the csv file to parquet with explicit column types
       (bounded memory, spills to disk);
    3. the number of rows of the parquet file is checked against
       `SELECT count(*)` in postgres;
    4. the temporary csv file is removed, and the parquet file is renamed
       from `.part` to its final name (an interrupted export leaves no
       partial file behind).
The temporary file needs as much free disk space as the uncompressed table
(about 30 GB for MIMIC-IV chartevents, more for AmsterdamUMCdb
numericitems): "tmp_dir" (in "postgres_client" or in the source's "postgres"
block) puts it on a large disk. Default: {data_path}/pg_tmp/.

Column types mimic the csv.gz -> parquet conversion of the official files:
    * integers and booleans -> BIGINT, floating point / numeric -> DOUBLE,
    * timestamps -> 'YYYY-MM-DD HH24:MI:SS' strings, dates -> 'YYYY-MM-DD',
    * char(n) -> trimmed strings (char columns are blank-padded in PostgreSQL),
    * NULL -> null.

Connection and credentials
--------------------------
The settings of a source (built by etl_config.py) may contain:
    service       name of a libpq service (recommended), defined in your
                  personal pg_service.conf;
    host, port, dbname, user
                  explicit settings (override those of the service);
    service_file, passfile
                  non-default locations of pg_service.conf / pgpass.conf;
    psql          path of the psql executable (default: psql in the PATH).
Settings that are not given are left to libpq, which reads PGSERVICE,
PGHOST, PGPORT, PGDATABASE and PGUSER from the environment.
The password is never stored in the code or in the configuration: psql
reads it from pgpass.conf (%APPDATA%/postgresql/pgpass.conf on Windows,
~/.pgpass elsewhere) or from the PGPASSWORD environment variable. psql is
run with -w (never prompt): a missing password fails immediately.
"""
import os
import shutil
import subprocess
from pathlib import Path

import resource_limits

_INT_TYPES = {'smallint', 'integer', 'bigint'}
_FLOAT_TYPES = {'double precision', 'real', 'numeric'}


def _conninfo(cfg):
    """libpq connection string built from the non-secret settings."""
    def quote(v):
        return "'" + str(v).replace('\\', '\\\\').replace("'", "\\'") + "'"
    return ' '.join(f'{k}={quote(cfg[k])}'
                    for k in ('service', 'host', 'port', 'dbname', 'user')
                    if cfg.get(k))


def _psql_cmd(cfg, sql):
    psql = cfg.get('psql') or shutil.which('psql') or 'psql'
    cmd = [psql, '-X', '-w', '-q', '-v', 'ON_ERROR_STOP=1']
    conninfo = _conninfo(cfg)
    if conninfo:
        cmd += ['-d', conninfo]
    return cmd + ['-c', sql]


def _env(cfg):
    env = dict(os.environ)
    env['PGCLIENTENCODING'] = 'UTF8'
    if cfg.get('service_file'):
        env['PGSERVICEFILE'] = str(cfg['service_file'])
    if cfg.get('passfile'):
        env['PGPASSFILE'] = str(cfg['passfile'])
    return env


def _decode_message(raw):
    """psql messages are in the console encoding (cp1252 on a French
    Windows), the data in UTF-8."""
    try:
        return raw.decode('utf-8')
    except UnicodeDecodeError:
        import locale
        return raw.decode(locale.getpreferredencoding(False), 'replace')


def _query_lines(cfg, sql):
    out = subprocess.run(_psql_cmd(cfg, sql) + ['-At', '-F', '\t'],
                         capture_output=True, env=_env(cfg), check=False)
    if out.returncode != 0:
        raise RuntimeError(_decode_message(out.stderr))
    return [line.split('\t') for line in out.stdout.decode('utf-8').splitlines() if line]


def table_columns(cfg, schema, table):
    """[(column_name, data_type), ...] of schema.table, in table order."""
    rows = _query_lines(cfg, f"""
        SELECT column_name, data_type FROM information_schema.columns
        WHERE table_schema = '{schema}' AND table_name = '{table}'
        ORDER BY ordinal_position""")
    if not rows:
        raise ValueError(f'Table {schema}.{table} not found in the database '
                         f'(check the schema/tables settings and the connection).')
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
            # 0/1 like in the csv files.
            exprs.append(f'{col}::int AS {col}')
            types[name] = 'BIGINT'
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
    tmp_dir = Path(cfg.get('tmp_dir') or pth_tgt.parent / 'pg_tmp')  # see module docstring
    tmp_dir.mkdir(parents=True, exist_ok=True)
    pth_csv = tmp_dir / f'{schema}.{table}.csv'
    pth_part = Path(str(pth_tgt) + '.part')

    select, types = _select_and_types(table_columns(cfg, schema, table))
    sql = f'COPY (SELECT {select} FROM "{schema}"."{table}") TO STDOUT WITH (FORMAT csv, HEADER true)'
    try:
        with open(pth_csv, 'wb') as f:
            out = subprocess.run(_psql_cmd(cfg, sql), stdout=f, stderr=subprocess.PIPE,
                                 env=_env(cfg), check=False)
        if out.returncode != 0:
            raise RuntimeError(f'psql failed on {schema}.{table}: '
                               f'{_decode_message(out.stderr)}')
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


def check_connection(cfg):
    """Runs `SELECT 1` and returns the name of the connected database.
    Raises RuntimeError with the psql message if the connection fails."""
    return _query_lines(cfg, 'SELECT current_database()')[0][0]


def export_tables(cfg, tables, raw_parquet_dir, overwrite=False):
    """
    Exports several tables to raw_parquet_dir.
    tables: [(schema, table, parquet_file_name), ...].
    Existing parquet files are kept unless overwrite is True, so that an
    interrupted export resumes where it stopped.
    """
    database = check_connection(cfg)
    print(f'Connected to postgres database "{database}".', flush=True)
    for schema, table, name in tables:
        tgt = Path(raw_parquet_dir) / name
        if tgt.is_file() and not overwrite:
            print(f'{tgt} exists, skipped (set overwrite_raw_parquet to export again).')
            continue
        pg_table_to_parquet(cfg, schema, table, tgt)
