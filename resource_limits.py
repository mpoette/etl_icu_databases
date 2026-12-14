"""
Applies the resource limits of config.json. Import this module first in every
entry script, before polars is imported: POLARS_MAX_THREADS is only read when
polars is loaded.
"""
import json
import os
from pathlib import Path


def _config_value(key, default):
    try:
        with open(Path(__file__).parent / 'config.json') as f:
            return json.load(f)[key]['value']
    except (OSError, KeyError, ValueError):
        return default


POLARS_MAX_THREADS = int(_config_value('polars_max_threads', 6))
DUCKDB_THREADS = int(_config_value('duckdb_threads', 6))
DUCKDB_MEMORY_LIMIT = str(_config_value('duckdb_memory_limit', '8GB'))

os.environ.setdefault('POLARS_MAX_THREADS', str(POLARS_MAX_THREADS))
