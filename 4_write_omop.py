"""
At this point, the dataset is ready to be written to the OMOP format.
Most tables are very quickly written. Only the drug_exposure and measurement 
variables require a lot of time. 

Two kinds of outputs are written (see 'omop_output_path' in paths.json):
    * {omop_output_path}/blended/ : one OMOP database with all source databases
    * {omop_output_path}/{dataset}/ : one OMOP database per source database
"""
import resource_limits  # noqa: F401  (must come before polars)
import etl_config
from blended_preprocessing.omop_conversion import OMOP_converter

# Databases listed in "datasets" in paths.json (default: every configured source).
DATASETS = etl_config.load_paths()['datasets']

for source_dataset in [None] + DATASETS:
    print(f"\n===== OMOP: {source_dataset or 'blended'} =====")
    converter = OMOP_converter(initialize_tables=True,
                               source_dataset=source_dataset)

    converter.observation_period_table()
    converter.measurement_table()
    try:
        converter.drug_exposure_table()
    except UserWarning as e:
        # Disabled by the BlendedICU authors until doses are fully OMOP-ized.
        print(f'DRUG_EXPOSURE skipped: {e}')
