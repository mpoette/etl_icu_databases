'''
This code generates the mapping between ingredients from the OMOP standard
vocabulary and the drugnames in the source databases.

The omop_medication module creates a ohdsi_icu_medications.csv table
which contains brand names for a number of ingredients.
This file can be completed by a manual_icu_meds.csv file that lists additional
ingredients or additional synonyms or brand names for an ingredient in the
ohdsi vocabulary.

The medication_mapping module searches the labels in the source databases
and creates a json file listing all labels associated to an ingredient for each
source database.

Inputs: the Athena vocabulary ('vocabulary' in paths.json) and the files
of auxillary_files/. Run it once, before the other steps.
'''
import resource_limits  # noqa: F401  (must come before polars)

import etl_config
from omopize.omop_medications import OMOP_Medications
from omopize.medication_mapping import MedicationMapping
from omopize.omop_diagnoses import DiagnosesMapping
from omop_cdm import omop_parquet 

pth_dic = etl_config.load_paths()
datasets = pth_dic['datasets']

omop_parquet.convert_to_parquet(pth_dic)

om = OMOP_Medications(pth_dic)

ingredient_to_drug = om.run()

mm = MedicationMapping(pth_dic, datasets=datasets)

# The drug names of the source databases are read from the versioned
# auxillary_files/medication_mapping_files/drugnames.parquet. With
# load_drugnames=False they would be read again from the raw csv files
# (which do not exist for a postgres source) and the versioned file would be
# overwritten. medications.json is a regenerated mapping for inspection: the
# pipeline itself uses auxillary_files/medications_v11.json.
medication_json = mm.run(load_drugnames=True, fname='medications.json')

# Only MIMIC-IV has diagnoses among the migrated databases.
diag_datasets = [d for d in datasets if d == 'mimic4']
if diag_datasets:
    dm = DiagnosesMapping(pth_dic, datasets=diag_datasets)
