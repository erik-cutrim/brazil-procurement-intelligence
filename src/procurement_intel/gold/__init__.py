"""Gold (Stage 5): dbt models on DuckDB over one Silver run, written as Parquet marts.

Batch only. dbt and DuckDB live in the ``gold`` extra and never in the API image.
"""

# Version of the Gold marts' contract with the serving schema; a column change bumps it.
GOLD_VERSION = "gold-v2"
