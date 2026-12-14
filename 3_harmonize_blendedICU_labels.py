"""
Processing of the BlendedICU dataset. 
The raw timeseries data of the blendedICU dataset is already computed at step 2
Only the labels processing needs to be done to get the complete raw dataset.

blendedicuTSP creates the processed blendedICU dataset by adding resampling, 
missing values imputation and clipping&normalization steps. All these steps 
are optional and customizable using the config.json file.
"""

import resource_limits  # noqa: F401  (must come before polars)
import etl_config
from blended_preprocessing.flat_and_labels import blended_FLProcessor
from blended_preprocessing.diagnoses import blended_DiagProcessor

# Databases listed in "datasets" in paths.json (default: every configured source).
DATASETS = etl_config.load_paths()['datasets']

flp = blended_FLProcessor(datasets=DATASETS)
flp.run_flat_and_labels()

# Only MIMIC-IV has diagnoses among the migrated databases.
diag_datasets = [d for d in DATASETS if d == 'mimic4']
if diag_datasets:
    dp = blended_DiagProcessor(datasets=diag_datasets)
    dp.run()
