from pathlib import Path

import duckdb

import resource_limits


def _athena_csv_to_parquet(source_pth, target_pth, types=None,
                           memory_limit=None):
    '''
    Streams an Athena vocabulary file to parquet with DuckDB.
    Athena files are tab-separated and unquoted: quoting is disabled so that
    a concept name containing a `"` cannot merge or shift rows.
    '''
    print(f'Loading {source_pth}')
    tmp_dir = Path(target_pth).parent / 'duckdb_tmp'
    tmp_dir.mkdir(parents=True, exist_ok=True)

    opts = ["delim='\t'",
            "header=true",
            "quote=''",
            "escape=''",
            "sample_size=-1",
            "auto_type_candidates=['BIGINT', 'DOUBLE', 'VARCHAR']"]
    if types:
        types_sql = ', '.join(f"'{c}': '{t}'" for c, t in types.items())
        opts.append(f'types={{{types_sql}}}')

    if memory_limit is None:
        memory_limit = resource_limits.DUCKDB_MEMORY_LIMIT
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{memory_limit}'")
        con.execute(f"SET threads={int(resource_limits.DUCKDB_THREADS)}")
        con.execute(f"SET temp_directory='{tmp_dir.as_posix()}'")
        con.execute(f"""COPY (SELECT * FROM read_csv('{Path(source_pth).as_posix()}',
                                                     {', '.join(opts)}))
                        TO '{Path(target_pth).as_posix()}' (FORMAT parquet)""")
    finally:
        con.close()
    print(f' --> Saved {target_pth}')


def convert_to_parquet(pth_dic):
    '''
    Writes larger csv files to parquet for faster access.
    Does not proceed if target files already exist.

    concept_id is written as a regular column (no pandas index): readers
    set the index themselves when they need one.
    '''
    pth_voc = pth_dic['vocabulary']
    source_pth_concept = pth_voc+'CONCEPT.csv'
    source_pth_concept_relationship = pth_voc+'CONCEPT_RELATIONSHIP.csv'
    target_pth_concept = pth_voc+'CONCEPT.parquet'
    target_pth_concept_relationship = pth_voc+'CONCEPT_RELATIONSHIP.parquet'

    if not Path(target_pth_concept).is_file():
        _athena_csv_to_parquet(source_pth_concept,
                               target_pth_concept,
                               types={'concept_id': 'BIGINT',
                                      'concept_code': 'VARCHAR'})
    if not Path(target_pth_concept_relationship).is_file():
        _athena_csv_to_parquet(source_pth_concept_relationship,
                               target_pth_concept_relationship,
                               types={'concept_id_1': 'BIGINT',
                                      'concept_id_2': 'BIGINT'})
