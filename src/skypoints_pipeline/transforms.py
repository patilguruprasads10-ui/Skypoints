from __future__ import annotations

from pyspark.sql import DataFrame, Column, functions as F
from pyspark.sql.window import Window


COUNTRY_NORMALIZATION_MAP = {
    "AU": "AUS",
}


def parse_flexible_date(col: Column) -> Column:
    """Parse mixed date formats seen in flat files and country CSV extracts."""
    cleaned = F.trim(col)
    padded_8 = F.lpad(cleaned, 8, "0")
    return F.coalesce(
        F.to_date(cleaned, "yyyy-MM-dd"),
        F.to_date(cleaned, "yyyyMMdd"),
        F.to_date(cleaned, "M/d/yyyy"),
        F.to_date(padded_8, "MMddyyyy"),
    )


def parse_raw_pipe_lines(raw_df: DataFrame) -> DataFrame:
    """Parse pipe-delimited raw lines, filtering only detail ('D') records."""
    parts = F.split(F.col("raw_line"), r"\|")
    parsed = (
        raw_df.withColumn("record_type", F.upper(F.trim(parts.getItem(1))))
        .filter(F.col("record_type") == "D")
        .select(
            F.nullif(F.trim(parts.getItem(2)), F.lit("")).alias("member_name"),
            F.nullif(F.trim(parts.getItem(3)), F.lit("")).alias("member_id"),
            parse_flexible_date(parts.getItem(4)).alias("enrollment_date"),
            parse_flexible_date(parts.getItem(5)).alias("last_flight_date"),
            F.upper(F.nullif(F.trim(parts.getItem(6)), F.lit(""))).alias("tier_code"),
            F.nullif(F.trim(parts.getItem(7)), F.lit("")).alias("agent_name"),
            F.upper(F.nullif(F.trim(parts.getItem(8)), F.lit(""))).alias("state_code"),
            F.upper(F.nullif(F.trim(parts.getItem(9)), F.lit(""))).alias("raw_country"),
            F.trim(parts.getItem(10)).cast("int").alias("post_code"),
            parse_flexible_date(parts.getItem(11)).alias("date_of_birth"),
            F.upper(F.nullif(F.trim(parts.getItem(12)), F.lit(""))).alias("is_active"),
            F.col("record_ts"),
            F.col("source_file_name"),
        )
    )
    return normalize_country_codes(parsed)


def normalize_country_codes(df: DataFrame) -> DataFrame:
    """Standardize country codes (e.g., AU -> AUS)."""
    expr = F.col("raw_country")
    for src_code, dst_code in COUNTRY_NORMALIZATION_MAP.items():
        expr = F.when(F.col("raw_country") == src_code, F.lit(dst_code)).otherwise(expr)
    return df.withColumn("country_code", expr).drop("raw_country")


def enrich_staging_metrics(df: DataFrame, as_of_date: str | None = None) -> DataFrame:
    """Add derived AGE and STALE_MEMBER_FLAG (> 90 days since last flight)."""
    ref_date = F.to_date(F.lit(as_of_date)) if as_of_date else F.current_date()

    age_col = F.when(
        F.col("date_of_birth").isNull(), F.lit(None).cast("int")
    ).otherwise(
        F.floor(F.months_between(ref_date, F.col("date_of_birth")) / 12).cast("int")
    )

    stale_col = (
        F.when(F.col("last_flight_date").isNull(), F.lit(True))
        .when(F.datediff(ref_date, F.col("last_flight_date")) > 90, F.lit(True))
        .otherwise(F.lit(False))
    )

    return df.withColumn("age", age_col).withColumn("stale_member_flag", stale_col)


def validate_members(df: DataFrame, as_of_date: str | None = None) -> tuple[DataFrame, DataFrame]:
    """Split staging DataFrame into (valid_df, quarantine_df) based on DQ rules."""
    ref_date = F.to_date(F.lit(as_of_date)) if as_of_date else F.current_date()

    reason = (
        F.when(F.col("member_id").isNull() | (F.trim(F.col("member_id")) == ""), F.lit("MISSING_MEMBER_ID"))
        .when(F.length(F.col("member_id")) > 18, F.lit("MEMBER_ID_TOO_LONG"))
        .when(F.col("member_name").isNull() | (F.trim(F.col("member_name")) == ""), F.lit("MISSING_MEMBER_NAME"))
        .when(F.col("enrollment_date").isNull(), F.lit("INVALID_ENROLLMENT_DATE"))
        .when(F.col("country_code").isNull() | (F.trim(F.col("country_code")) == ""), F.lit("MISSING_COUNTRY_CODE"))
        .when(F.col("date_of_birth").isNotNull() & (F.col("date_of_birth") > ref_date), F.lit("FUTURE_DOB"))
        .when(
            F.col("last_flight_date").isNotNull()
            & F.col("enrollment_date").isNotNull()
            & (F.col("last_flight_date") < F.col("enrollment_date")),
            F.lit("FLIGHT_BEFORE_ENROLLMENT"),
        )
        .otherwise(F.lit("OK"))
    )

    flagged = df.withColumn("dq_failure_reason", reason)
    valid_df = flagged.filter(F.col("dq_failure_reason") == "OK").drop("dq_failure_reason")
    quarantine_df = flagged.filter(F.col("dq_failure_reason") != "OK")
    return valid_df, quarantine_df


def deduplicate_latest_member(df: DataFrame) -> DataFrame:
    """Enforce 'latest record wins' per member_id ordered by record_ts descending."""
    window_spec = Window.partitionBy("member_id").orderBy(F.col("record_ts").desc())
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def flatten_redemptions(raw_json_df: DataFrame) -> DataFrame:
    """Flatten semi-structured JSON redemption payloads into an atomic table."""
    exploded = raw_json_df.select(
        F.trim(F.col("`member id`")).alias("member_id"),
        F.to_date(F.trim(F.col("feed_date")), "yyyyMMdd").alias("feed_date"),
        F.explode(F.col("redemptions")).alias("txn"),
    )
    return exploded.select(
        F.trim(F.col("txn.txn_id")).alias("txn_id"),
        F.col("member_id"),
        F.col("feed_date"),
        F.to_date(F.trim(F.col("txn.txn_date")), "yyyyMMdd").alias("txn_date"),
        F.trim(F.col("txn.partner")).alias("partner_name"),
        F.col("txn.miles_redeemed").cast("long").alias("miles_redeemed"),
        F.upper(F.trim(F.col("txn.status"))).alias("status"),
    )
