import os
from pathlib import Path

import polars as pl
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from database_processing.dataprocessor import DataProcessor


class DataPreparator(DataProcessor):
    """
    Step 1 (extraction) of a source database. Subclasses first convert the
    raw tables to parquet with convert_raw_tables(), from csv files or from
    PostgreSQL depending on the source type set in paths.json, then build the
    extracted tables with lazy polars queries on those parquet files.
    """
    def __init__(self, dataset, col_stayid):
        super().__init__(dataset)
        self.col_stayid = col_stayid

        self.chunksize = 10_000_000  # chunksize in csv reader
        self.inch_to_cm = 2.54
        self.lbs_to_kg = 0.454
        self.seconds_in_a_day = 24*60*60
        self.seconds_in_an_hour = 60*60

    @staticmethod
    def _get_name_as_parquet(pth):
        pth = Path(pth).name
        extensions = "".join(Path(pth).suffixes)
        pth = pth.removesuffix(extensions)
        return pth + '.parquet'

    def _clip_time(self, df, col_offset='resultoffset'):
        idx = ((df[col_offset] < df[self.col_los])
               & (df[col_offset] > -self.preadm_anteriority*24*3600))
        return df.loc[idx].drop(columns=self.col_los)

    def _keepvars(self, df, col_variable, keepvars=None):
        if keepvars is None:
            return df
        return df.loc[df[col_variable].isin(keepvars)]

    def get_labels(self, lazy=False):
        if lazy:
            self.labels = pl.scan_parquet(self.labels_savepath)
            self.stays = self.labels.select(self.col_stayid).unique().collect().to_numpy()

        elif self.labels is None:
            self.labels = self.load(self.labels_savepath)
            self.stays = self.labels[self.col_stayid].unique()
        
        if self.labels is None:
            raise ValueError('Run gen_labels first !')


    def convert_raw_tables(self, tables, **write_kwargs):
        """
        Writes the raw tables of the source database to
        {data_path}/{dataset}_data/raw_parquet/{table}.parquet.

        tables: list of (csv_path, schema, table) where
            * csv_path is relative to the source folder ('icu/chartevents.csv.gz');
              its name gives the parquet file name ('chartevents.parquet');
            * schema, table locate the same table in PostgreSQL (the table can
              be renamed with "tables" in the postgres settings).
        write_kwargs are passed to write_as_parquet (csv sources only).

        Existing parquet files are kept (the conversion is done once and an
        interrupted run resumes) unless overwrite_raw_parquet is set.
        """
        overwrite = self.overwrite_raw_parquet
        if self.source_type == 'postgres':
            from database_processing.postgres_export import export_tables
            renamed = self.pg_cfg.get('tables', {})
            export_tables(self.pg_cfg,
                          [(schema, renamed.get(table, table), self._get_name_as_parquet(csv_pth))
                           for csv_pth, schema, table in tables],
                          self.raw_as_parquet_pth,
                          overwrite=overwrite)
            return
        if not self.source_pth:
            raise ValueError(f'No folder given for the {self.dataset} files: set '
                             f'sources.{self.dataset}.path in paths.json.')
        for csv_pth, _, _ in tables:
            src = self._find_source_file(self.source_pth + csv_pth.lstrip('/'))
            tgt = self.raw_as_parquet_pth + self._get_name_as_parquet(csv_pth)
            if Path(tgt).is_file() and not overwrite:
                print(f'{tgt} exists, skipped (set overwrite_raw_parquet to convert again).')
                continue
            self.write_as_parquet(src, tgt, **write_kwargs)

    @staticmethod
    def _find_source_file(pth):
        """
        Returns pth, or the same file with the other compression: releases
        are distributed as .csv.gz but are often stored decompressed (.csv),
        and DuckDB reads both. Raises FileNotFoundError if neither exists.
        """
        pth = Path(pth)
        if pth.is_file():
            return str(pth)
        other = (pth.with_suffix('') if pth.suffix == '.gz'
                 else pth.with_name(pth.name + '.gz'))
        if other.is_file():
            return str(other)
        raise FileNotFoundError(f'{pth} not found (nor {other.name}).')

    # Encodings that DuckDB's CSV reader handles natively.
    _DUCKDB_ENCODINGS = {None: 'utf-8',
                         'utf-8': 'utf-8',
                         'utf8': 'utf-8',
                         'iso-8859-1': 'latin-1',
                         'latin-1': 'latin-1',
                         'latin1': 'latin-1',
                         # Read as latin-1 when possible, else transcoded,
                         # see _single_byte_source().
                         'cp1252': 'latin-1',
                         'windows-1252': 'latin-1'}

    # pandas dtypes used in astype_dic -> DuckDB types.
    _DUCKDB_TYPES = {str: 'VARCHAR',
                     float: 'DOUBLE',
                     int: 'BIGINT'}

    @staticmethod
    def write_as_parquet(pth_src,
                         pth_tgt,
                         astype_dic={},
                         chunksize=1e8,
                         encoding=None,
                         sep=',',
                         src_is_multiple_parquet=False,
                         memory_limit=None,
                         temp_directory=None):
        """
        Converts a (possibly gzipped) csv file to parquet.
        memory_limit defaults to duckdb_memory_limit in config.json.

        DuckDB is used whenever possible: it streams the file with a bounded
        memory footprint (`memory_limit`) and spills to `temp_directory` if
        needed. The former pandas implementation (chunks of `chunksize` rows)
        is kept as a fallback for multi-parquet sources, for encodings that
        DuckDB does not support (e.g. 'unicode_escape' for HiRID), and as a
        safety net for latin-1 input that DuckDB still rejects. Single-byte
        files containing bytes 0x80-0x9F (Windows-1252 punctuation, which
        DuckDB's latin-1 reader refuses) are first transcoded to a temporary
        UTF-8 file (`_single_byte_source`), so DuckDB can still be used.
        """
        print(f'Writing {pth_tgt}')
        Path(pth_tgt).parent.mkdir(exist_ok=True)
        # Written under a temporary name, renamed when complete: an
        # interrupted conversion never leaves a truncated parquet file.
        pth_final, pth_tgt = pth_tgt, str(pth_tgt) + '.part'

        enc_key = encoding.lower() if isinstance(encoding, str) else encoding
        if (not src_is_multiple_parquet
                and enc_key in DataPreparator._DUCKDB_ENCODINGS):
            import duckdb
            duckdb_encoding = DataPreparator._DUCKDB_ENCODINGS[enc_key]
            if temp_directory is None:
                temp_directory = str(Path(pth_final).parent / 'duckdb_tmp')
            # Windows-1252 bytes 0x80-0x9F (rejected by DuckDB's latin-1
            # reader) are transcoded to a temporary UTF-8 file first, so
            # that e.g. 0x92 becomes a right single quote.
            pth_utf8 = None
            if duckdb_encoding == 'latin-1':
                pth_utf8 = DataPreparator._single_byte_source(pth_src, temp_directory)
            try:
                DataPreparator._write_as_parquet_duckdb(
                    pth_utf8 or pth_src,
                    pth_tgt,
                    astype_dic=astype_dic,
                    encoding='utf-8' if pth_utf8 else duckdb_encoding,
                    sep=sep,
                    memory_limit=memory_limit,
                    temp_directory=temp_directory)
                os.replace(pth_tgt, pth_final)
                print('  -> Done')
                return
            except duckdb.InvalidInputException as exc:
                # Safety net: if DuckDB still rejects the latin-1 input,
                # fall back to the pandas reader below, whose codec decodes
                # every byte.
                if 'latin-1' not in str(exc):
                    raise
                print(f'  DuckDB cannot read {pth_src} (latin-1 file with C1 '
                      f'control bytes), converting with pandas instead '
                      f'(slower, more memory).')
            finally:
                if pth_utf8:
                    Path(pth_utf8).unlink(missing_ok=True)

        pqwriter = None

        def _read_chunks(pth_src, src_is_multiple_parquet):
            if src_is_multiple_parquet:
                return (pl.read_parquet(pth).to_pandas() for pth in Path(pth_src).iterdir())
            return pd.read_csv(pth_src,
                                chunksize=chunksize,
                                encoding=encoding,
                                sep=sep)
        
        df_chunks = _read_chunks(pth_src, src_is_multiple_parquet)


        for i, df in enumerate(df_chunks):
            astype_dic = {k:v for k, v in astype_dic.items() if k in df.columns}
            df = df.astype(astype_dic)
            table = pa.Table.from_pandas(df)
            if i == 0:
                pqwriter = pq.ParquetWriter(pth_tgt, table.schema)            
            pqwriter.write_table(table)
        
        if pqwriter:
            pqwriter.close()
            os.replace(pth_tgt, pth_final)
        print('  -> Done')

    @staticmethod
    def _open_binary(pth):
        import gzip
        return gzip.open(pth, 'rb') if str(pth).endswith('.gz') else open(pth, 'rb')

    @staticmethod
    def _single_byte_source(pth_src, temp_directory, chunk_size=64 * 2**20):
        """
        Handles csv files declared as latin-1 that are in fact Windows-1252
        (AmsterdamUMCdb: e.g. a single "’" byte 0x92 in listitems). DuckDB's
        latin-1 reader rejects the bytes 0x80-0x9F, which Windows-1252 uses
        for characters such as ’ € œ.

        The file is scanned in chunks (bounded memory). Returns None if it has
        no such byte: DuckDB then reads it as latin-1 directly. Otherwise the
        file is transcoded from Windows-1252 to a temporary UTF-8 file in
        temp_directory, whose path is returned (the caller deletes it). The
        five bytes undefined in Windows-1252 are kept as their latin-1 code
        points, so no byte is lost.
        """
        import codecs
        import re

        c1_bytes = re.compile(rb'[\x80-\x9f]')
        with DataPreparator._open_binary(pth_src) as f:
            while chunk := f.read(chunk_size):
                if c1_bytes.search(chunk):
                    break
            else:
                return None

        def _latin1_fallback(err):
            return (err.object[err.start:err.end].decode('latin-1'), err.end)

        codecs.register_error('cp1252_latin1_fallback', _latin1_fallback)
        Path(temp_directory).mkdir(parents=True, exist_ok=True)
        pth_utf8 = Path(temp_directory) / (Path(pth_src).name.split('.')[0] + '.utf8.csv')
        print(f'  {Path(pth_src).name} contains Windows-1252 characters: '
              f'transcoding to {pth_utf8}', flush=True)
        decoder = codecs.getincrementaldecoder('cp1252')(errors='cp1252_latin1_fallback')
        with DataPreparator._open_binary(pth_src) as f, open(pth_utf8, 'w', encoding='utf-8', newline='') as out:
            while chunk := f.read(chunk_size):
                out.write(decoder.decode(chunk))
            out.write(decoder.decode(b'', final=True))
        return str(pth_utf8)

    @staticmethod
    def _write_as_parquet_duckdb(pth_src,
                                 pth_tgt,
                                 astype_dic={},
                                 encoding='utf-8',
                                 sep=',',
                                 memory_limit=None,
                                 temp_directory=None):
        """
        Streams a csv(.gz) file to parquet with DuckDB.

        Type inference mimics the former pandas behaviour: only integers,
        floats and strings are inferred, so that dates stay as strings and
        the existing `.str.to_datetime()` calls keep working. The whole file
        is sampled (sample_size=-1) so that a late value cannot contradict
        the inferred type.
        """
        import duckdb
        import resource_limits

        if memory_limit is None:
            memory_limit = resource_limits.DUCKDB_MEMORY_LIMIT

        if temp_directory is None:
            temp_directory = str(Path(pth_tgt).parent / 'duckdb_tmp')
        Path(temp_directory).mkdir(parents=True, exist_ok=True)

        def _quote(s):
            return "'" + str(s).replace("'", "''") + "'"

        # astype_dic is shared between several files: keep only the columns
        # present in this one (DuckDB rejects unknown columns).
        header = pd.read_csv(pth_src, sep=sep, nrows=0, encoding=encoding).columns
        types = {col: DataPreparator._DUCKDB_TYPES.get(dtype, 'VARCHAR')
                 for col, dtype in astype_dic.items() if col in header}
        read_opts = [f"delim={_quote(sep)}",
                     "header=true",
                     f"encoding={_quote(encoding)}",
                     "sample_size=-1",
                     "auto_type_candidates=['BIGINT', 'DOUBLE', 'VARCHAR']"]
        if types:
            types_sql = ', '.join(f'{_quote(c)}: {_quote(t)}'
                                  for c, t in types.items())
            read_opts.append(f'types={{{types_sql}}}')

        con = duckdb.connect()
        try:
            con.execute(f"SET memory_limit={_quote(memory_limit)}")
            con.execute(f"SET threads={int(resource_limits.DUCKDB_THREADS)}")
            con.execute(f"SET temp_directory={_quote(Path(temp_directory).as_posix())}")
            con.execute(f"""COPY (SELECT * FROM read_csv({_quote(Path(pth_src).as_posix())},
                                                         {', '.join(read_opts)}))
                            TO {_quote(Path(pth_tgt).as_posix())} (FORMAT parquet)""")
        finally:
            con.close()

    def split_and_save_chunks(self, df, savepath):
        self.chunk_idx = 0
        shuffled_stays = (self.labels[self.col_stayid]
                          .drop_duplicates()
                          .sample(frac=1, random_state=self.SEED))

        for start in range(0, len(shuffled_stays), self.n_patient_chunk):
            stay_chunk = shuffled_stays.iloc[start:start+self.n_patient_chunk]
            df_chunk = df.loc[df[self.col_stayid].isin(stay_chunk)]
            self.save_chunk(df_chunk, savepath)

    def save_chunk(self, chunk, savepath):
        Path(savepath).mkdir(exist_ok=True)
        chunk_savepath = f'{savepath}chunk_{self.chunk_idx}.parquet'
        self.save(chunk, chunk_savepath)
        self.chunk_idx += 1
    
    def pl_prepare_tstable(self,
                            lf,
                            itemid_label=None,
                            id_mapping={},
                            rename_dic={},
                            col_variable='variable',
                            col_intime=None,
                            col_measuretime=None,
                            col_offset=None,
                            col_mergestayid=None,
                            keepvars=None,
                            unit_offset='second',
                            unit_los='second',
                            cast_to_float=True,
                            col_value=None,
                            additional_expr=None
                            ):
        
        if cast_to_float and col_value is None:
            raise RuntimeError('Specify col_value when ensure_float is True.')
        
        def _map_itemids(lf, itemid_label, id_mapping):
            if itemid_label:
                # Unmapped ids are kept (as strings), like polars 0.20's replace.
                str_mapping = {str(k): v for k, v in id_mapping.items()}
                return lf.with_columns(
                    pl.col(itemid_label).cast(pl.String).replace(str_mapping).alias(col_variable)
                    )
            return lf
        
        def _clip_time(lf):
            lf = (lf.filter((pl.col(self.col_offset) < pl.col(self.col_los))
                      & (pl.col(self.col_offset) > pl.duration(days=-self.preadm_anteriority))
                      )
                  .drop(self.col_los)
                  )
            return lf
        
        def _compute_offset(lf, col_measuretime, col_intime):
            if col_measuretime:
                lf = (lf
                 .with_columns(
                    (pl.col(col_measuretime) - pl.col(col_intime)).alias(self.col_offset)
                    )
                .drop(col_measuretime, col_intime)
                )

            return lf
        
        def _offset_to_duration(lf, col_offset, alias, unit):
            if col_offset:
                t_mul = {
                    'millisecond': 1e-3,
                    'second': 1,
                    'minute': 60,
                    'hour': 60*60,
                    'day': 60*60*24
                    }
                
                lf = lf.with_columns(
                    pl.duration(seconds=pl.col(col_offset).mul(t_mul[unit])).alias(alias)
                    )
            return lf
        
        def _keepvars(lf, col_variable, keepvars=None):
            if keepvars is not None:
                if isinstance(keepvars, pl.DataFrame):
                    keepvars = keepvars.to_series()
                return lf.filter(pl.col(col_variable).is_in(list(keepvars)))

            return lf
        
        def _expressions(col_value, cast_to_float, additional_expr):
            '''
            Casts values to float32
            '''
            expr = [] if additional_expr is None else additional_expr
            if cast_to_float:
                expr.append(pl.col(col_value).cast(pl.Float32, strict=False))
            return expr
        
        def _dropnull_values(lf, col_value):
            if col_value is not None:
                lf = lf.drop_nulls(col_value)
            return lf
        
        if col_mergestayid is None:
            col_mergestayid = self.col_stayid
        
        labels = self.labels.lazy()
        
        labels_columns = labels.collect_schema().names()
        if not labels_columns:
            raise RuntimeError('labels is empty.')
        
        selec_cols = list(dict.fromkeys(col for col in [col_mergestayid, self.col_stayid, self.col_los, col_intime]
                                        if col in labels_columns))
        
        dropcols = [col_offset] if (col_offset!=self.col_offset) and (col_offset is not None) else []

        lf = (lf
              .rename(rename_dic)
              .pipe(_map_itemids,
                    itemid_label=itemid_label,
                    id_mapping=id_mapping)
              .join(labels.select(selec_cols), on=col_mergestayid, how='left')
              .pipe(_compute_offset,
                    col_measuretime=col_measuretime,
                    col_intime=col_intime)
            .pipe(_offset_to_duration,
                  col_offset=col_offset,
                  alias=self.col_offset,
                  unit=unit_offset)
            .pipe(_clip_time)
            .pipe(_keepvars, col_variable=col_variable, keepvars=keepvars)
            .with_columns(
                _expressions(col_value, cast_to_float, additional_expr)
                )
            .pipe(_dropnull_values, col_value=col_value)
            .drop(dropcols)
              )
        return lf

