from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from skypoints_pipeline.transforms import deduplicate_latest_member


def apply_country_updates(
    existing_country_tables: dict[str, DataFrame],
    incoming_valid_df: DataFrame,
) -> dict[str, DataFrame]:
    """
    Apply 'latest record wins' updates across per-country DataFrames.
    If a member moved from country A to country B, remove them from A and upsert into B.
    """
    latest_incoming = deduplicate_latest_member(incoming_valid_df)
    moved_or_updated_ids = latest_incoming.select("member_id", F.col("country_code").alias("latest_country"))

    updated_tables: dict[str, DataFrame] = {}
    all_countries = set(existing_country_tables.keys()).union(
        {r["country_code"] for r in latest_incoming.select("country_code").distinct().collect()}
    )

    for country in sorted(all_countries):
        current_df = existing_country_tables.get(country)
        incoming_for_country = latest_incoming.filter(F.col("country_code") == country)

        if current_df is None:
            updated_tables[country] = incoming_for_country
            continue

        # Remove rows whose member_id is in incoming batch (either updated here or moved away)
        retained_df = current_df.join(moved_or_updated_ids, on="member_id", how="left_anti")
        updated_tables[country] = retained_df.unionByName(incoming_for_country, allowMissingColumns=True)

    return updated_tables
