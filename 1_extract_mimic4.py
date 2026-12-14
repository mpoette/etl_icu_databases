"""
Step 1 for MIMIC-IV: extracts the data used by the pipeline.

Source (sources.mimic4 in paths.json, see etl_config.py):
    * "type": "files": the csv.gz files of the official release, in
      "path" (folders hosp/ and icu/);
    * "type": "postgres": a PostgreSQL database loaded with the MIMIC-IV
      scripts (schemas mimiciv_hosp / mimiciv_icu). The tables are exported
      by database_processing/postgres_export.py; the connection uses a libpq
      service or environment variables, and the password comes from
      pgpass.conf or PGPASSWORD, never from the configuration.

Outputs: {data_path}/mimic4_data/raw_parquet/ (raw tables, written once)
and the extracted tables in {data_path}/mimic4_data/.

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
