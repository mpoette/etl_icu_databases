"""
Step 1 for AmsterdamUMCdb: extracts the data used by the pipeline.

Source (sources.amsterdam in paths.json, see etl_config.py):
    * "type": "files": the csv.gz files of the release, in "path";
    * "type": "postgres": a PostgreSQL database containing the tables
      admissions, drugitems, listitems and numericitems in the schema
      sources.amsterdam.postgres.schema. Connection as for MIMIC-IV (libpq
      service or environment variables, password in pgpass.conf or
      PGPASSWORD).

Outputs: {data_path}/amsterdam_data/raw_parquet/ (raw tables, written once)
and the extracted tables in {data_path}/amsterdam_data/.
Approximate running time: 
    * raw_tables_to_parquet()  30min #only run once. csv.gz -> parquet with no data changes.
    * gen_* : 11min
"""
import resource_limits  # noqa: F401  (must come before polars)
from amsterdam_preprocessing.AmsterdamPreparator import AmsterdamPreparator

ams_prep = AmsterdamPreparator(
    admission_pth='admissions.csv.gz',
    drugitems_pth='drugitems.csv.gz',
    numericitems_pth='numericitems.csv.gz',
    listitems_pth='listitems.csv.gz')

ams_prep.raw_tables_to_parquet()

ams_prep.gen_labels()
ams_prep.gen_treatment_limitation()
ams_prep.gen_medication()
ams_prep.gen_listitems_timeseries()
ams_prep.gen_num_timeseries()
