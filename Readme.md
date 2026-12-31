etl_icu_databases
===

OMOP CDM ETL for **MIMIC-IV** and **AmsterdamUMCdb**, giving one OMOP
database per source database and one blended OMOP database.

The code is derived from [BlendedICU](https://github.com/USM-CHU-FGuyon/BlendedICU)
(MIT License, copyright Matthieu Oliver, see `LICENSE`), whose git history is
kept. The [original README](#original-readme) follows this guide: it describes
the processing steps in detail.

**No patient data is included.** Access to MIMIC-IV
([PhysioNet](https://physionet.org/content/mimiciv/)) and AmsterdamUMCdb
([Amsterdam Medical Data Science](https://amsterdammedicaldatascience.nl/))
requires your own credentialed access and data use agreement. Keep the source
data, the intermediate files and the OMOP outputs out of synchronised or
shared folders.

Contents
---
1. [Installation](#installation)
2. [Configuration](#configuration): folders, sources (files or PostgreSQL), credentials
3. [Running the ETL](#running-the-etl)
4. [Files produced](#files-produced)
5. [Vocabulary: INDICATE concept sets](#vocabulary-indicate-concept-sets)
6. [Adding a variable](#adding-a-variable)
7. [Source-specific mappings and known data issues](#source-specific-mappings-and-known-data-issues)
8. [Changes from BlendedICU](#changes-from-blendedicu)

Installation
---
The recommended way is [uv](https://docs.astral.sh/uv/getting-started/installation/),
which installs Python 3.11 and the exact versions of the dependencies by itself.

**Without creating an environment.** `run_etl.py` declares its dependencies
in its header ([PEP 723](https://peps.python.org/pep-0723/)), locked in
`run_etl.py.lock`. uv installs them in a cached environment, also used by the
steps that `run_etl.py` launches:
```bash
uv run run_etl.py --check
uv run run_etl.py
```

**With a project environment** (`.venv/`, from `pyproject.toml` and
`uv.lock`), to run the scripts one by one or work on the code:
```bash
uv sync                                  # add --extra figures for the article figures
uv run python 2_harmonize_mimic4.py
```

**With conda** (no locked versions):
```bash
conda env create -f env.yml -n etl_icu
conda activate etl_icu
python run_etl.py --check
```

Python 3.11 to 3.13, polars 2.2, pandas 2.2, pyarrow, DuckDB. A PostgreSQL
source also needs the `psql` client, installed with PostgreSQL; it is not a
Python package.

The OMOP vocabulary is downloaded from [Athena](https://athena.ohdsi.org/)
with at least the vocabularies SNOMED, LOINC, RxNorm, RxNorm Extension, UCUM
and OMOP Extension. Unzip it in the folder given by `vocabulary` (step 0
converts `CONCEPT.csv` and `CONCEPT_RELATIONSHIP.csv` to parquet).

Configuration
---
Two files are read by every step:

| File | Versioned | Content |
|---|---|---|
| `paths.json` | **no** (personal) | folders and sources, read by `etl_config.py` |
| `config.json` | yes | processing options and resource limits |

### `paths.json`
Copy the template and edit it:
```bash
cp paths.example.json paths.json
```
```json
{
  "data_path": "D:/etl_icu/work/",
  "omop_output_path": "D:/etl_icu/omop_data/",
  "vocabulary": "D:/athena/vocabulary/",
  "datasets": ["mimic4", "amsterdam"],
  "sources": {
    "mimic4": {
      "type": "files",
      "path": "D:/physionet/mimic-iv-3.1/",
      "postgres": {"service": "mimiciv",
                   "schemas": {"icu": "mimiciv_icu", "hosp": "mimiciv_hosp"}}
    },
    "amsterdam": {
      "type": "postgres",
      "path": "D:/amsterdamumcdb/1.0.2/",
      "postgres": {"service": "amsterdamumcdb", "schema": "amsterdamumcdb"}
    }
  },
  "postgres_client": {"psql": null, "tmp_dir": null},
  "overwrite_raw_parquet": false
}
```

| Key | Meaning |
|---|---|
| `data_path` | intermediate ETL files (needs room: about 2× the source data) |
| `omop_output_path` | final OMOP outputs (default: `{data_path}/omop_data/`) |
| `vocabulary` | Athena vocabulary folder (default: `auxillary_files/OMOP_vocabulary/`) |
| `datasets` | databases to process (default: those in `sources`) |
| `sources.<db>.type` | `"files"`: csv.gz files of the official release; `"postgres"`: a PostgreSQL database |
| `sources.<db>.path` | folder of the csv.gz files (MIMIC-IV: the folder that contains `hosp/` and `icu/`) |
| `sources.<db>.postgres` | connection without password: `service` (recommended) and/or `host`, `port`, `dbname`, `user`; MIMIC-IV `schemas`, AmsterdamUMCdb `schema`; optional `tables` to rename tables, e.g. `{"numericitems": "numericitems_v2"}` |
| `postgres_client.psql` | path of `psql` if it is not in the PATH |
| `postgres_client.tmp_dir` | temporary csv files of the exports (default `{data_path}/pg_tmp/`); needs as much room as the largest uncompressed table |
| `postgres_client.service_file`, `passfile` | non-default locations of `pg_service.conf` / `pgpass.conf` |
| `overwrite_raw_parquet` | convert the raw tables again even if their parquet files exist |

Relative paths are resolved from the root of the repository. Another
configuration file can be used with `run_etl.py --config my_paths.json` or the
`ETL_PATHS` environment variable. `auxillary_files`, `user_input` and
`medication_mapping_files` default to the folders of the repository and can
be overridden in the same way. The former flat keys of BlendedICU
(`mimic4_source_path`...) are still accepted.

### PostgreSQL sources and credentials
A database is read from PostgreSQL with `"type": "postgres"` (or
`--mimic4-source postgres` / `--amsterdam-source postgres`). The tables are
exported with `psql` to temporary csv files, converted to parquet with DuckDB,
and their row counts are checked against PostgreSQL. The parquet files are
the same as with the csv.gz files, so the rest of the pipeline does not
depend on the source type.

**No password is stored in the repository or accepted in `paths.json`, and no
password option exists on the command line** (a `password` key is refused).
Keep the connection settings in your personal libpq service file and the
password in your personal password file:

| | Service file | Password file |
|---|---|---|
| Windows | `%APPDATA%\postgresql\.pg_service.conf` | `%APPDATA%\postgresql\pgpass.conf` |
| Linux / macOS | `~/.pg_service.conf` | `~/.pgpass` (`chmod 600`) |

```ini
# .pg_service.conf
[mimiciv]
host=localhost
port=5432
dbname=mimiciv
user=YOUR_USER
```
```text
# pgpass.conf: hostname:port:database:username:password
localhost:5432:mimiciv:YOUR_USER:YOUR_PASSWORD
```
`paths.json` then only contains `"service": "mimiciv"`. The libpq
environment variables (`PGSERVICE`, `PGHOST`, `PGPORT`, `PGDATABASE`,
`PGUSER`, `PGPASSWORD`) also work. `psql` is run with `-w`: a missing password
fails immediately instead of waiting for input.

Expected tables:
* MIMIC-IV, as created by the
  [MIMIC-IV PostgreSQL scripts](https://github.com/MIT-LCP/mimic-code/tree/main/mimic-iv/buildmimic/postgres):
  `mimiciv_icu.{chartevents, d_items, icustays, inputevents, outputevents}`
  and `mimiciv_hosp.{admissions, d_icd_diagnoses, d_labitems, diagnoses_icd, labevents, patients}`.
* AmsterdamUMCdb: `admissions`, `drugitems`, `listitems`, `numericitems` in the
  schema `sources.amsterdam.postgres.schema`, with the columns of the csv files.

### `config.json`
Processing options of BlendedICU (resampling, imputation, clipping, see the
file) and resource limits:

| Key | Default | Meaning |
|---|---|---|
| `polars_max_threads` | 6 | threads used by polars |
| `duckdb_threads` | 6 | threads used by DuckDB for the conversions to parquet |
| `duckdb_memory_limit` | `"8GB"` | DuckDB memory limit; above it, DuckDB writes to disk |

With these values, the whole ETL on MIMIC-IV (from PostgreSQL) used at most
about 3 GB of RAM on a 6-core, 32 GB machine.

Running the ETL
---
`run_etl.py` (`uv run run_etl.py`, or `python run_etl.py` in an environment)
runs the steps one after the other, each in its own Python process, and stops at the first error. Command line options override
`paths.json`.

```bash
uv run run_etl.py --check                        # show the settings, test PostgreSQL connections
uv run run_etl.py                                # every step
uv run run_etl.py --steps 2 3 4                  # some steps
uv run run_etl.py --datasets mimic4              # MIMIC-IV only
uv run run_etl.py --mimic4-source postgres --mimic4-pg-service mimiciv
uv run run_etl.py --amsterdam-source files --amsterdam-path D:/amsterdamumcdb/1.0.2/
uv run run_etl.py --data-dir D:/etl_icu/work --output-dir D:/etl_icu/omop_data
uv run run_etl.py --help                         # every option
```

| Step | Script | Does |
|---|---|---|
| 0 | `0_prepare_files.py` | vocabulary to parquet, medication mapping |
| 1 | `1_extract_mimic4.py`, `1_extract_amsterdam.py` | raw tables to parquet (once), extraction |
| 2 | `2_harmonize_mimic4.py`, `2_harmonize_amsterdam.py` | names, units, bounds of each database |
| 3 | `3_harmonize_blendedICU_labels.py` | blended labels and diagnoses |
| 4 | `4_write_omop.py` | OMOP CDM, blended and per database |

The settings used are written to `{data_path}/etl_run_config.json`. Each
script can also be run on its own (`uv run python 2_harmonize_mimic4.py`): it then
reads `paths.json`, or the file given by `ETL_PATHS`.

The raw tables are converted to parquet once: later runs reuse them (use
`--overwrite-raw` to convert them again). An interrupted conversion leaves no
partial file behind.

Files produced
---
```
{data_path}/
    mimic4_data/raw_parquet/      raw tables (parquet), step 1
    mimic4_data/                  extracted tables, step 1
    amsterdam_data/...            same for AmsterdamUMCdb
    blended_data/                 harmonized data, steps 2-3
    pg_tmp/                       temporary csv files of PostgreSQL exports (emptied)
    etl_run_config.json           settings of the last run_etl.py run
{omop_output_path}/
    blended/                      OMOP CDM tables (parquet) of all databases
    mimic4/                       OMOP CDM tables of MIMIC-IV only
    amsterdam/                    OMOP CDM tables of AmsterdamUMCdb only
```
The identifiers are the same in the blended and per-database outputs: each
per-database output is the subset of the blended one for that database.

Vocabulary: INDICATE concept sets
---
The concepts and units of `auxillary_files/user_input/timeseries_variables.csv`
are aligned with the [INDICATE data dictionary](https://indicate-eu.github.io/data-dictionary/#/concept-sets):
each `concept_id` belongs to the INDICATE concept set of the variable
(`auxillary_files/user_input/indicate_concept_sets.csv`), and the
`unit_concept_id` is the unit recommended by INDICATE. Check it with:
```bash
uv run python -m omopize.check_indicate
```
It downloads the INDICATE concept sets from GitHub and exits with an error if
a concept is not in its set.

Adding a variable
---
A numeric time series variable is added to the `MEASUREMENT` table in four
places:
1. `auxillary_files/user_input/timeseries_variables.csv`: one row with the
   standard `concept_id` (taken from the INDICATE concept set if there is one,
   otherwise a standard LOINC or SNOMED concept), the blended name, the label
   in each database (MIMIC-IV: `label` of `d_items` / `d_labitems`;
   AmsterdamUMCdb: `item`), `user_min` / `user_max`, `is_numeric`,
   `agg_method` (`mean` or `last`) and the `unit_concept_id` of the target unit.
2. `auxillary_files/user_input/indicate_concept_sets.csv`: the INDICATE concept
   set of the variable (left empty if there is none), then
   `uv run python -m omopize.check_indicate`.
3. If the source unit differs from the target unit: a conversion in
   `_harm_expressions_mimic4` / `_harm_expressions_amsterdam`
   (`database_processing/timeseriesprocessor.py`), keyed by the **blended** name.
4. MIMIC-IV only: the label in `_timeseries_keepvars` (chartevents) or
   `_lab_keepvars` (labevents) of `mimic4_preprocessing/mimic4preparator.py`.
   AmsterdamUMCdb items are selected from the csv file automatically.

Then run steps 1 to 4 again (`uv run run_etl.py --steps 1 2 3 4`); the raw
parquet files are reused. Only numeric variables go to `MEASUREMENT`; drugs
are mapped in `auxillary_files/medications_v11.json` and diagnoses in
`auxillary_files/diagnoses.json`.

Source-specific mappings and known data issues
---
This ETL converts and maps the source data; it does **not** clean outliers.
Values are kept as recorded, apart from the bounds `user_min` / `user_max` of
`timeseries_variables.csv` inherited from BlendedICU. Outliers are left to a
separate, downstream script. The issues below were measured on the full
data (AmsterdamUMCdb 1.0.2 and MIMIC-IV, December 2026 run) and are documented
so that this script can deal with them.

### AmsterdamUMCdb items merged into one variable
Several items measure the same variable. Each is renamed and converted from
the unit of each row (`ITEM_ALIASES`, `TARGET_UNITS` and `UNIT_FACTORS` in
`amsterdam_preprocessing/AmsterdamPreparator.py`); a row in a unit without
a known conversion is dropped.

| Variable | Item (itemid) | Unit | Rows in numericitems | Conversion |
|---|---|---|---|---|
| paCO2 | pCO2 (bloed) (9990) | mmHg | 659,807 | none |
| paCO2 | PCO2 (bloed) - kPa (21213) | kPa | 9,464 | × 7.50062 → mmHg |
| paO2 | PO2 (bloed) (9996) | mmHg | 654,417 | none |
| paO2 | PO2 (bloed) - kPa (21214) | kPa | 9,392 | × 7.50062 → mmHg |
| plateau_pressure | Pauze druk (12280) | cmH2O | 310,638 | none |
| plateau_pressure | Plateau druk (8878) | mbar | 20,958 | × 1.01972 → cmH2O |

Not included: `PCO2` (6846) and `PO2` (7433), about 25,000 rows each in
mmHg, whose name does not say whether the sample is arterial.

Apart from the merges above, each variable uses **one** AmsterdamUMCdb item,
as in BlendedICU. Items that measure the same variable and are not used
(possible extensions, not decided):

| Variable | Item used | Other items (itemid) |
|---|---|---|
| temperature | Temp Bloed | 13058, 13059, 13060, 13061, 13062, 13952, 16110 |
| respiratory_rate | Ademfreq. (12266, ventilator) | 8874 (monitor), 8873 |
| FiO2 | FiO2 % (6699) | 12279 (O2 concentratie, 15.6 million rows), 12369, 16246 |
| potassium | K (onv.ISE) (bloed) (10285) | 9927, 6835, 9556 |
| sodium | Natrium (bloed) (9924) | 10284, 6840, 9555 |
| urine_output | UrineCAD | other urine items |
| several labs | current lab items | older lab items (7433, 6846, 6848, 6810, 6778, 6836, 6850...) |

### Times of readmissions (AmsterdamUMCdb)
`measuredat`, `start` and `stop` are milliseconds since the patient's
**first** ICU admission; `admissions.admittedat` is 0 for a first admission
and > 0 for the 2,997 readmissions (of 23,106 admissions). The ETL subtracts
`admittedat` (`AmsterdamPreparator._offset_from_admission`) for
numericitems, listitems, the Glasgow scores and drugitems. Before this fix,
the measurements of readmissions were dated too late and most were dropped
beyond the length of stay (heart rate kept for 24 % of their rows, against
99.9 % for first admissions).

### Glasgow Coma Scale (AmsterdamUMCdb)
The scores are computed from `valueid` of the listitems, following the
official [gcs.sql](https://github.com/AmsterdamUMC/AmsterdamUMCdb/blob/master/amsterdamumcdb/sql/common/legacy/gcs.sql).
Scores with a missing component have no total and are not exported. MIMIC-IV
has the three components but no total score (as in BlendedICU).

### Values to handle downstream
Share of values in the OMOP `MEASUREMENT` table:

| Variable | Database | Rows | Issue |
|---|---|---|---|
| noninvasive systolic / diastolic / mean blood pressure | AmsterdamUMCdb | about 155,000 each | 5.3 % equal to 0 (about 2,000 persons) |
| noninvasive blood pressures | MIMIC-IV | about 4,065,000 each | < 0.01 % equal to 0 |
| tidal_volume_setting | AmsterdamUMCdb | 41,710 | 33.4 % below 20 mL (144 persons): probably another unit or a ventilator code; values below 1 are already multiplied by 1000 (litres → mL, as in BlendedICU) |
| tidal_volume_setting | MIMIC-IV | 327,368 | 0.8 % equal to 0 |

### Source encoding (AmsterdamUMCdb)
The csv files are declared latin-1 but are Windows-1252 (one `’`, byte 0x92,
in listitems). Files containing such bytes are transcoded to a temporary
UTF-8 file before the conversion to parquet
(`DataPreparator._single_byte_source`).

Changes from BlendedICU
---
- **Sources**: each database can be read from its csv.gz files or from
  PostgreSQL (`database_processing/postgres_export.py`), credentials outside
  the repository; folders and sources in one personal `paths.json`
  (`etl_config.py`); command line `run_etl.py`.
- **Dependencies**: uv (`pyproject.toml`, `uv.lock`, PEP 723 header of
  `run_etl.py` locked in `run_etl.py.lock`); `env.yml` kept for conda.
- **Memory use**: csv → parquet with DuckDB (bounded memory), lazy polars
  queries written with `sink_parquet`, deduplication by patient bucket
  instead of a global `unique()`, thread limits (`resource_limits.py`,
  imported first by every script).
- **polars 2.x**: code migrated from polars 0.20.
- **Outputs**: blended OMOP and one OMOP output per database.
- **Vocabulary**: concepts and units aligned with INDICATE, `check_indicate`.
- **Bug fixes**: `MEASUREMENT.person_id` always 0, measurement dates, int32
  truncation of `location_id`, GCS motor/verbal swap, MIMIC-IV glucose left in
  mg/dL, wrong unit concepts, ventilator mode codes exported as numeric
  measurements, shared state between successive OMOP converters, step 0
  overwriting the versioned list of drug names; AmsterdamUMCdb: Glasgow
  scores empty (computed from a text column) and two wrong item rules,
  kPa blood gases and most plateau pressures ignored, Windows-1252 files
  rejected, `.csv` files not found, times of readmissions not relative to
  their own admission (see
  [known data issues](#source-specific-mappings-and-known-data-issues)).
- **Prediction targets** (DyPO-ICU: death or withdrawal of treatment,
  without using the future):
  * MIMIC-IV death = death **in the ICU** (`admissions.deathtime` before the
    ICU `outtime` + `icu_death_tolerance_hours`, 6 h by default in
    `config.json`), stay by stay. It was `hospital_expire_flag`, a death
    anywhere in the hospital, shared by every ICU stay of the admission and
    dated at ICU discharge. AmsterdamUMCdb already counts deaths in the ICU
    only (`destination == 'Overleden'`). The former flag is kept in the
    labels as `hospital_mortality`.
  * AmsterdamUMCdb treatment limitation ("Beleid", listitems 10673): first
    level II or III = limitation, first level III = withdrawal, timed at
    `registeredat` (`AmsterdamPreparator.gen_treatment_limitation`, step 1).
    Written to `OBSERVATION` with `observation_concept_id` 0 and
    `observation_source_value` `limitation_therapeutique` /
    `arret_therapeutique`, `observation_datetime` = ICU admission + delay.
    No equivalent is extracted from MIMIC-IV yet.
  * Every stay starts on 2000-01-01, so the real years of admission are kept
    in `OBSERVATION` (`observation_source_value` `admission_year_group`,
    `value_as_string`; MIMIC-IV: `anchor_year_group` shifted to the year of
    the stay, AmsterdamUMCdb: `admissionyeargroup`), and the order of the
    stays of a patient in `VISIT_OCCURRENCE.preceding_visit_occurrence_id`.
  * Tests on invented data: `uv run python tests/test_target_fixes.py`.
  * `upper_los` in `config.json` is read but not applied
    (`harmonize_los` is never called): the stays are not cut at 14 days.

Limitations: only MIMIC-IV and AmsterdamUMCdb were migrated and tested (the
eICU, HiRID and MIMIC-III scripts are as in BlendedICU, files only);
`DRUG_EXPOSURE` is still disabled, as in BlendedICU. Both databases were run
on their full data (MIMIC-IV from PostgreSQL, AmsterdamUMCdb 1.0.2 from csv
files); the CONCEPT table used for those runs was not the Athena vocabulary.

Original README
===

Welcome to the BlendedICU code repository
---
This is the repository from [Introducing the BlendedICU dataset, the first harmonized, international intensive care dataset](https://www.sciencedirect.com/science/article/abs/pii/S153204642300223X)

[ResearchGate link](https://www.researchgate.net/publication/374201062_Introducing_the_BlendedICU_dataset_the_first_harmonized_international_intensive_care_dataset) 

Abstract
---
**Objective**
This study introduces the **BlendedICU** dataset, a massive dataset of international intensive care data. This dataset aims to facilitate generalizability studies of machine learning models, as well as statistical studies of clinical practices in the intensive care units.

**Methods**
Four publicly available and patient-level intensive care databases were used as source databases. A unique and customizable preprocessing pipeline extracted clinically relevant patient-related variables from each source database. Variables were then harmonized and standardized to the Observational Medical Outcomes Partnership (OMOP) Common Data Format. Finally, a brief comparison was carried out to explore differences in the source databases.

**Results**
The **BlendedICU** dataset features 41 timeseries variables as well as the exposure times to 113 active ingredients extracted from the AmsterdamUMCdb, eICU, HiRID, and MIMIC-IV databases. This resulted in a database of more than 309000 intensive care admissions, spanning over 13 years and three countries. We found that data collection, drug exposure, and patient outcomes varied strongly between source databases.

**Conclusion**
The variability in data collection, drug exposure, and patient outcomes between the source databases indicated some dissimilarity in patient phenotypes and clinical practices between different intensive care units. This demonstrated the need for generalizability studies of machine learning models. This study provides the clinical data research community with essential data to build efficient and generalizable machine learning models, as well as to explore clinical practices in intensive care units around the world.


```
@article{Oliver2023Introducing,
title = {Introducing the BlendedICU dataset, the first harmonized, international intensive care dataset},
journal = {Journal of Biomedical Informatics},
volume = {146},
pages = {104502},
year = {2023},
issn = {1532-0464},
doi = {https://doi.org/10.1016/j.jbi.2023.104502},
url = {https://www.sciencedirect.com/science/article/pii/S153204642300223X},
author = {Matthieu Oliver and Jérôme Allyn and Rémi Carencotte and Nicolas Allou and Cyril Ferdynus},
keywords = {OMOP common data format, Intensive care unit database, Data integration}
}
```
This repository contains the codes and files that allow the creation of the 
BlendedICU dataset from the AmsterdamUMCdb, eICU, HiRID, MIMIC-III and MIMIC-IV databases.

[<img src="plot/kdeplot.png" width="600"/>](plot/kdeplot.png)

Before you begin
---

The codes require some user input to run. 
#### `paths.json` 
*In this repository, see [Configuration](#configuration) instead: the format below is the former one (still accepted).*

Fill the following paths in the `path.json` file. The file should be formatted as such:
```
{
  "data_path": "pth/to/BLENDED_ICU/",
  "eicu_source_path":"pth/to/eicu/installation/",
  "mimic3_source_path": "pth/to/mimic3/installation/",
  "mimic4_source_path": "pth/to/mimic4/installation/",
  "amsterdam_source_path": "pth/to/amsterdam/installation/",
  "hirid_source_path": "pth/to/hirid/installation/",
  "auxillary_files": "auxillary_files/",
  "vocabulary" : "auxillary_files/OMOP_vocabulary/",
  "user_input" : "auxillary_files/user_input/",
  "medication_mapping_files": "auxillary_files/medication_mapping_files/"
}
```
#### `config.json` 
This file contains parameters for customization of the processing pipeline. 
See the content of this file for a description of each parameter.

#### `user_input/`: 
This directory contains the mappings of categorical flat variables (
`admission_origins.json`, `discharge_location.json`, `unit_type_v2.json`) and the mapping of the 
timeseries variables (`timeseries_variables.csv`). Additionaly, `timeseries_variables.csv` contains 
processing options for each timeseries variables, such user-defined minimum and maximum values, as well
as the choice of the aggregation method for downsampling ('last' or 'mean').

##### JSON files
The json files in the `user_input/` directory are structured as follows:
```
{
    "Category_in_blendedicu":[
        "category1_from_some_database",
        "category2",
        "CategOry"
    ],
    "another_category":[
        "this_category_in_mimic",
        "multiple_other_names_for_the_same_category"
]
}
```
A name can only appear in a single category. Category names are case-sensitive.

##### `timeseries_variables.csv`
This file contains the correspondence of variable names from source databases. It is formatted as follows:

```
concept_id;blended;eicu;mimic;amsterdam;hirid;categories;user_min;user_max;is_numeric;agg_method;unit_concept_id
4239408;heart_rate;Heart Rate;Heart Rate;Hartfrequentie;Heart rate;Vitals;0;;1;mean;8541
```
It also contains preprocessing options, such as user-defined minimum and maximum allowable values, and the aggregation method ('last' or 'mean') used when downsampling the original data.


#### Vocabulary
The OMOP vocabulary should be downloaded from https://athena.ohdsi.org/ and include the following vocabularies 'OMOP Extension', 'RxNorm Extension', 'RxNorm', 'LOINC', 'SNOMED'. The directory containing the vocabularies should then be placed in the location specified in paths.json.

**Note:** For better performance, the user should convert the csv files to `parquet` files. 
```
import pandas as pd
pd.read_csv('CONCEPT.csv', sep='\t').to_parquet('CONCEPT.parquet')
```
#### Python versions and packages
We provided the `env.yml` file that lists all dependencies. This code requires Python>=3.9.
This code utilizes the `.parquet` format using the pyarrow library as a backend of pandas. This format facilitates the handling of large dataframes, notably because of faster I/O operations and efficient compression.

Running the pipeline
---

#### Step 0. File preparation

Run `0_prepare_files.py` to create the medication mapping file. The default output is already available in the repository at `auxillary_files/medications_v9.json`. This file contains all the labels corresponding to the included ingredients.

#### Step 1. Database extraction
`1_{dataset}.py` runs the extraction pipeline, it utilises the DataPreparator and MedicationProcessor objects.
1. Flat data is extracted and stored into a `labels.parquet` file.
2. Timeseries data is converted to parquet format as well. Some ununsed variables are dropped at this stage. All timestamps are converted into seconds since admission. In some cases the parquet are saved by chunks of 1000 patients to reduce the memory requirements of the process.
3. Drug exposures are processed using the medication mapping file produced at stage 0. This creates a `medication.parquet` file which contains standardized drug administrations.

#### Step 2. Harmonization
`2_{dataset}.py` runs the harmonization pipeline, it utilises the TimeseriesProcessor and FlatAndLabelsProcessor objects.
1. The timeseries are harmonized to common labels and units between all databases. Some user-defined bounds are applied to the data. The raw harmonized data is saved in the `formatted_timeseries/` and `formatted_medications/` directories. Then, these timeseries are resampled to hourly data and saved to the `partially_processed_timeseries/` directory.
2. Flat categorical variables are mapped to standardized categories. Flat numerical vairables such as length of stay, heights, weights are converted to the same units. Finally an index for each icu stay that is unique in the BlendedICU dataset, it is constituted as follows: {source_database}-{stay_id_in_source_database}

#### Step 3. BlendedICU processing
`3_BlendedICU.py` utilises the TimeseriesProcessor and FlatAndLabelsProcessor objects. It runs a customizable processing pipeline using the partially-processed files from the harmonization step.
1. Flat variables of all soruce databases are concatenated. Some user options are then available for processing: `FLAT_FILL_MEDIAN`, `FLAT_NORMALIZE`, `FLAT_CLIP`. See `config.json` for more detail. The output is saved as `preprocessed_labels.parquet`.
2. Timeseries are processed with four available options: `FORWARD_FILL`, `TS_FILL_MEDIAN`, `TS_CLIP`, and `TS_NORMALIZE`. See `config.json` for more detail. The output is saved in the `preprocessed_timeseries/` directory. A parquet file is created for each icu stay. Note that pandas allows loading a list of parquet files by using the following syntax: ```pd.read_parquet([pth1, pth2])```

#### Step 4. OMOP conversion
`4_write_omop.py` writes the harmonized BlendedICU database to the Observational Medical Outcomes Partnership Common Data Model. The MEASUREMENT and DRUG_EXPOSURE tables are saved as parquet by chunks of 1000 patients. We provide the option to save the data as csv, but the resulting database would exceed 300Go.

#### Steps 5 & 6. Producing the tables and Figures of the article
These files are used to reproduce the tables, figures and appendices of the article in latex-compatible format. They were not as deeply documented as the rest of the code but were included for completeness.

Concluding remarks
---
These codes are meant to be maintained and improved and we welcome any questions, suggestions or bug reports in the Issues section of our GitHub repository.
