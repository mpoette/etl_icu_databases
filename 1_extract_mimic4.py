"""
This code extracts the data from the MIMIC-IV dataset 
('mimic_source_path' in paths.json).

It creates a set of .parquet files at the specified path 
('mimic' in paths.json). 
Source of the tables:
    * if 'mimic4_postgres' is set in paths.json, the tables are streamed from
      the postgres database (database_processing/postgres_export.py). The
      password is read by psql from %APPDATA%/postgresql/pgpass.conf or from
      the PGPASSWORD environment variable, never from paths.json;
    * otherwise the csv.gz files of 'mimic4_source_path' are converted.

Approximate running time: 
    * raw_tables_to_parquet()  19min #only run once. csv.gz -> parquet with no data changes.
    * gen_* : 1min
"""
import resource_limits  # noqa: F401  (must come before polars)
from mimic4_preprocessing.mimic4preparator import mimic4Preparator

mimic4_prep = mimic4Preparator(
    chartevents_pth='/icu/chartevents.csv.gz',                         
    labevents_pth='/hosp/labevents.csv.gz',
    d_labitems_pth='hosp/d_labitems.csv.gz',
    admissions_pth='hosp/admissions.csv.gz',
    diagnoses_pth='hosp/diagnoses_icd.csv.gz',
    d_diagnoses_pth='hosp/d_icd_diagnoses.csv.gz',
    d_items_pth='icu/d_items.csv.gz',
    inputevents_pth='icu/inputevents.csv.gz',
    outputevents_pth='icu/outputevents.csv.gz',
    icustays_pth='icu/icustays.csv.gz',
    patients_pth='hosp/patients.csv.gz')

mimic4_prep.raw_tables_to_parquet()

mimic4_prep.icustays = mimic4_prep.gen_icustays()
mimic4_prep.gen_labels()
mimic4_prep.gen_flat()
mimic4_prep.gen_medication()
mimic4_prep.gen_timeseriesoutputs()
mimic4_prep.gen_timeserieslab()
mimic4_prep.gen_timeseries()
mimic4_prep.gen_diagnoses()
